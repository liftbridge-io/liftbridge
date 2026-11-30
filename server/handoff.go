package server

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// handOffLeadership prepares partitions for this server stopping, so clients
// don't wait for followers to notice it's gone (ReplicaMaxLeaderTimeout) and
// for its leaders to drop it from their ISR (ReplicaMaxLagTime), as in Kafka's
// controlled shutdown. Within ShutdownHandoffTimeout it:
//
//   - hands off each partition it leads to a live, caught-up ISR member
//     (after taking no more publishes for it and letting received ones
//     commit), then leaves that partition's ISR while it keeps at least
//     MinISR members;
//   - leaves the ISR of partitions it follows, when they keep at least
//     max(2, MinISR) members, so their leaders don't wait for it and it isn't
//     picked to take over another partition.
//
// It stops following each partition whose ISR it left, so it doesn't fetch
// (and get added back) before it stops.
//
// Every failure is logged and the stop continues: followers' failover remains
// the fallback. It gives up early if there's no metadata leader to ask.
func (s *Server) handOffLeadership() {
	timeout := s.config.Clustering.ShutdownHandoffTimeout
	if timeout <= 0 {
		return
	}
	select {
	case <-s.raftInitialized:
	default:
		return
	}
	select {
	case <-s.shutdownCh:
		return
	default:
	}
	raft := s.getRaft()
	if raft == nil || raft.Leader() == "" {
		s.logger.Warn("Not handing off partition leadership on shutdown: no metadata leader")
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	start := time.Now()
	s.logger.Info("Handing off partition leadership before shutting down...")

	// A few passes: handing off may take a while, and this server may be
	// given another partition's leadership meanwhile (e.g. by another server
	// shutting down).
	for pass := 0; pass < 3 && ctx.Err() == nil; pass++ {
		if pass > 0 {
			// Let candidates fetch and the metadata settle before retrying.
			select {
			case <-ctx.Done():
			case <-time.After(200 * time.Millisecond):
			}
		}
		handedOff := s.handOffLedPartitions(ctx)
		led, left := s.leaveFollowedISRs(ctx)
		if led == 0 || !handedOff || !left {
			break
		}
	}
	s.logger.Infof("Finished handing off partition leadership in %s", time.Since(start))
}

// leaveFollowedISRs removes this server from the ISR of the partitions it
// follows, where that leaves at least max(2, MinISR) members. It returns how
// many partitions this server leads, and false if it gave up (the metadata
// leader is unreachable or failing).
func (s *Server) leaveFollowedISRs(ctx context.Context) (int, bool) {
	self := s.config.Clustering.ServerID
	led := 0
	for _, p := range s.localPartitions() {
		if p.IsPaused() {
			continue
		}
		leader, epoch := p.GetLeader()
		if leader == self {
			if p.ISRSize() > 1 {
				led++
			}
			continue
		}
		isr := p.GetISR()
		if !contains(isr, self) || len(isr) <= max(2, p.minISR) {
			continue
		}
		if ctx.Err() != nil {
			return led, false
		}
		st := s.shrinkSelf(ctx, p, leader, epoch)
		if st != nil {
			s.logger.Warnf("Failed to leave ISR of partition %s before shutting down: %s", p, st.Message())
			if st.Code() != codes.FailedPrecondition {
				return led, false
			}
			continue
		}
		p.stopFollowingForShutdown()
	}
	return led, true
}

// shrinkSelf asks to remove this server from the partition's ISR, on behalf of
// the given leader in the given epoch, waiting at most 2 seconds.
func (s *Server) shrinkSelf(ctx context.Context, p *partition, leader string, epoch uint64) *status.Status {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.metadata.ShrinkISR(reqCtx, &proto.ShrinkISROp{
		Stream:          p.Stream,
		Partition:       p.Id,
		ReplicaToRemove: s.config.Clustering.ServerID,
		Leader:          leader,
		LeaderEpoch:     epoch,
	})
}

const (
	// handoffConcurrency is how many partitions are handed off at once. The
	// metadata leader applies their Raft operations one at a time, so this
	// mostly overlaps the drains with them (see #512 for batching).
	handoffConcurrency = 4

	// handoffStartReserve is the least time left for a partition's handoff
	// to start: one in flight finishes even past the handoff timeout.
	handoffStartReserve = time.Second

	// handoffStepTimeout bounds each request of a partition's handoff.
	handoffStepTimeout = 2 * time.Second
)

// handOffLedPartitions hands off the partitions this server leads, a few at a
// time. It returns false if it gave up (no point in another pass): the
// metadata leader is gone, or the handoff timeout passed.
func (s *Server) handOffLedPartitions(ctx context.Context) bool {
	self := s.config.Clustering.ServerID
	var (
		wg       sync.WaitGroup
		slots    = make(chan struct{}, handoffConcurrency)
		gaveUp   int32
		deadline time.Time
	)
	if d, ok := ctx.Deadline(); ok {
		deadline = d
	}
	for _, p := range s.localPartitions() {
		if leader, _ := p.GetLeader(); leader != self || p.IsPaused() || p.ISRSize() <= 1 || p.isFencing() {
			continue
		}
		slots <- struct{}{}
		// Giving up stops new handoffs only: those in flight finish (a
		// request given up on may still apply on the metadata leader).
		if atomic.LoadInt32(&gaveUp) == 1 || ctx.Err() != nil ||
			(!deadline.IsZero() && time.Until(deadline) < handoffStartReserve) {
			<-slots
			atomic.StoreInt32(&gaveUp, 1)
			break
		}
		wg.Add(1)
		s.startGoroutine(func() {
			defer wg.Done()
			defer func() { <-slots }()
			if handoffHook != nil {
				handoffHook()
			}
			if s.handOffPartition(ctx, p) {
				atomic.StoreInt32(&gaveUp, 1)
			}
		})
	}
	wg.Wait()
	return atomic.LoadInt32(&gaveUp) == 0
}

// handoffHook, if set, is called when a partition's handoff starts (tests).
var handoffHook func()

// handOffPartition hands off the leadership of a partition this server leads
// to a live, caught-up ISR member, then leaves its ISR (while it keeps MinISR
// members). It returns true to give up on the other partitions (no metadata
// leader to ask).
//
// Once publishes are drained, every path ends in a leader change or resumes
// them. A leader change whose outcome is unknown (the request timed out or
// failed: it may still apply on the metadata leader) is watched for until it
// would have expired there, so this server isn't left in the new leader's ISR
// (the new leader couldn't commit without it until ReplicaMaxLagTime).
func (s *Server) handOffPartition(ctx context.Context, p *partition) bool {
	self := s.config.Clustering.ServerID
	candidate, epoch := p.handoffCandidate()
	if candidate == "" {
		s.logger.Warnf("Not handing off leadership of partition %s: no live, caught-up ISR member", p)
		return false
	}

	// Take no more publishes and let received ones commit (bounded), then
	// pick the candidate again: offsets advanced meanwhile.
	start := time.Now()
	drainCtx, cancel := context.WithTimeout(ctx, time.Second)
	ok := p.drainForHandoff(drainCtx, epoch)
	cancel()
	if !ok {
		return false // Not leading in this epoch anymore: nothing drained
	}
	if c, e := p.handoffCandidate(); c != "" && e == epoch {
		candidate = c
	}
	drained := time.Now()

	// Not bounded by the handoff timeout: a request given up on may still
	// apply.
	requested := time.Now()
	reqCtx, cancel := context.WithTimeout(context.Background(), handoffStepTimeout)
	st := s.metadata.HandOffPartitionLeader(reqCtx, &proto.ChangeLeaderOp{
		Stream:              p.Stream,
		Partition:           p.Id,
		Leader:              candidate,
		ExpectedLeader:      self,
		ExpectedLeaderEpoch: epoch,
	})
	cancel()
	changed := time.Now()
	if st != nil && st.Code() == codes.FailedPrecondition {
		// Refused (e.g. the candidate left the ISR): nothing will apply.
		s.logger.Warnf("Failed to hand off leadership of partition %s to %s: %s", p, candidate, st.Message())
		p.resumePublishes(epoch)
		return false
	}

	// Wait for the change to apply here; if the request failed, until it
	// would have expired on the metadata leader (its deadline started about
	// when the request was sent), or no metadata leader is known (nothing
	// can commit then, e.g. this is the last server of the cluster stopping).
	waitCtx, cancel := context.WithTimeout(context.Background(), handoffStepTimeout)
	unknown := func() bool { return false }
	if st != nil {
		cancel()
		waitCtx, cancel = context.WithDeadline(context.Background(), requested.Add(defaultRaftApplyTimeout))
		unknown = s.noMetadataLeader
	}
	newLeader, newEpoch, applied := waitForLeaderChangeUnless(waitCtx, p, self, epoch, unknown)
	cancel()
	if !applied {
		if st != nil {
			s.logger.Warnf("Failed to hand off leadership of partition %s to %s: %s", p, candidate, st.Message())
			p.resumePublishes(epoch)
			return s.noMetadataLeader()
		}
		return false // The epoch moved (e.g. a failover): nothing to resume
	}
	appliedAt := time.Now()
	s.logger.Infof("Handed off leadership of partition %s to %s", p, newLeader)

	// Leave the new leader's ISR so it doesn't wait for this server to
	// commit.
	if p.ISRSize() <= p.minISR {
		// Leaving would stop commits until this server is back and rejoins;
		// staying, the new leader resumes committing as soon as this server
		// fetches again after restarting.
		return false
	}
	shrinkCtx, cancel := context.WithTimeout(context.Background(), handoffStepTimeout)
	st = s.shrinkSelf(shrinkCtx, p, newLeader, newEpoch)
	cancel()
	if st != nil {
		s.logger.Warnf("Failed to leave ISR of partition %s after handing it off: %s", p, st.Message())
		return false
	}
	p.stopFollowingForShutdown()
	s.logger.Debugf("Handoff of partition %s took %s: drain %s, leader change %s, apply %s, leave ISR %s",
		p, time.Since(start), drained.Sub(start), changed.Sub(drained), appliedAt.Sub(changed),
		time.Since(appliedAt))
	return false
}

// noMetadataLeader reports whether no metadata leader is known.
func (s *Server) noMetadataLeader() bool {
	raft := s.getRaft()
	return raft == nil || raft.Leader() == ""
}

// waitForLeaderChange waits until the partition's leader is no longer self in
// the given epoch, and returns the new leader and epoch.
func waitForLeaderChange(ctx context.Context, p *partition, self string, epoch uint64) (string, uint64, bool) {
	return waitForLeaderChangeUnless(ctx, p, self, epoch, func() bool { return false })
}

// waitForLeaderChangeUnless is waitForLeaderChange, also giving up once stop
// returns true.
func waitForLeaderChangeUnless(ctx context.Context, p *partition, self string, epoch uint64,
	stop func() bool) (string, uint64, bool) {

	for {
		if leader, e := p.GetLeader(); leader != self || e != epoch {
			return leader, e, leader != self
		}
		if stop() {
			return "", 0, false
		}
		select {
		case <-ctx.Done():
			return "", 0, false
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// localPartitions returns the partitions this server is a replica of.
func (s *Server) localPartitions() []*partition {
	self := s.config.Clustering.ServerID
	var partitions []*partition
	for _, stream := range s.metadata.GetStreams() {
		for _, p := range stream.GetPartitions() {
			if contains(p.GetReplicas(), self) {
				partitions = append(partitions, p)
			}
		}
	}
	return partitions
}

func contains(values []string, value string) bool {
	for _, v := range values {
		if v == value {
			return true
		}
	}
	return false
}
