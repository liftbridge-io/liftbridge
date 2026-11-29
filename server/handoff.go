package server

import (
	"context"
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

// handOffLedPartitions hands off each partition this server leads. It returns
// false if it gave up (no point in another pass).
func (s *Server) handOffLedPartitions(ctx context.Context) bool {
	self := s.config.Clustering.ServerID
	for _, p := range s.localPartitions() {
		if ctx.Err() != nil {
			return false
		}
		if leader, _ := p.GetLeader(); leader != self || p.IsPaused() || p.ISRSize() <= 1 || p.isFencing() {
			continue
		}
		candidate, epoch := p.handoffCandidate()
		if candidate == "" {
			s.logger.Warnf("Not handing off leadership of partition %s: no live, caught-up ISR member", p)
			continue
		}

		// Take no more publishes and let received ones commit (bounded),
		// then pick the candidate again: offsets advanced meanwhile.
		drainCtx, cancel := context.WithTimeout(ctx, time.Second)
		ok := p.drainForHandoff(drainCtx, epoch)
		cancel()
		if !ok {
			continue
		}
		if c, e := p.handoffCandidate(); c != "" && e == epoch {
			candidate = c
		}

		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		st := s.metadata.HandOffPartitionLeader(reqCtx, &proto.ChangeLeaderOp{
			Stream:              p.Stream,
			Partition:           p.Id,
			Leader:              candidate,
			ExpectedLeader:      self,
			ExpectedLeaderEpoch: epoch,
		})
		cancel()
		if st != nil {
			s.logger.Warnf("Failed to hand off leadership of partition %s to %s: %s", p, candidate, st.Message())
			p.resumePublishes(epoch)
			if st.Code() != codes.FailedPrecondition {
				// The metadata leader is unreachable or failing (e.g. this
				// is the last server of the cluster stopping): don't spend
				// the rest of the time on the other partitions.
				return false
			}
			continue
		}

		// Wait for the change to apply here, then leave the new leader's ISR
		// so it doesn't wait for this server to commit.
		newLeader, newEpoch, applied := waitForLeaderChange(ctx, p, self, epoch)
		if !applied {
			continue
		}
		s.logger.Infof("Handed off leadership of partition %s to %s", p, newLeader)
		if p.ISRSize() <= p.minISR {
			// Leaving would stop commits until this server is back and
			// rejoins; staying, the new leader resumes committing as soon as
			// this server fetches again after restarting.
			continue
		}
		st = s.shrinkSelf(ctx, p, newLeader, newEpoch)
		if st != nil {
			s.logger.Warnf("Failed to leave ISR of partition %s after handing it off: %s", p, st.Message())
			continue
		}
		p.stopFollowingForShutdown()
	}
	return true
}

// waitForLeaderChange waits until the partition's leader is no longer self in
// the given epoch, and returns the new leader and epoch.
func waitForLeaderChange(ctx context.Context, p *partition, self string, epoch uint64) (string, uint64, bool) {
	for {
		if leader, e := p.GetLeader(); leader != self || e != epoch {
			return leader, e, leader != self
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
