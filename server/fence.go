package server

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc/codes"

	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// maxConcurrentFences limits how many fence attempts run at once (each makes
// a Raft proposal), so a server restarting with many led partitions doesn't
// flood the metadata leader.
const maxConcurrentFences = 16

// fenceKey identifies a partition leader epoch being fenced by this server.
// Partition objects are replaced (resume, restore), so the fence looks the
// partition up each time.
type fenceKey struct {
	stream    string
	partition int32
	epoch     uint64
}

// logEnd is a position in a partition's log: the largest leader epoch at most
// the fenced one, and that epoch's last offset. Entries of the same epoch at
// the same offset are identical, so of two logs the one with the larger
// (epoch, end) has every entry the other has up to its end, and more.
type logEnd struct {
	epoch uint64
	end   int64
}

func (a logEnd) longerThan(b logEnd) bool {
	return a.epoch > b.epoch || (a.epoch == b.epoch && a.end > b.end)
}

// memberEnd is what an ISR member reported about the fenced epoch.
type memberEnd struct {
	id       string
	answered bool // It reported its log end
	logEnd
}

// fenceAction is what fencing a restarted leader's epoch does next.
type fenceAction int

const (
	fenceWait    fenceAction = iota // Retry later
	fenceHandOff                    // Hand off to the member with the longest log
	fenceBump                       // Lead in a new leader epoch
)

// decideFence decides how to fence a leader epoch given this server's log end
// and what the other ISR members reported. Committed messages are on every
// ISR member, but writes aren't fsynced, so after a crash any of them may have
// lost some: the longest log takes over (or this server, in a new epoch, if
// it's the longest). While a member hasn't answered it may be the longest, so
// it waits, unless waitedEnough: a member silent that long would have been
// dropped from the ISR by a leader anyway.
func decideFence(own logEnd, members []memberEnd, waitedEnough bool) (fenceAction, string) {
	var (
		best       string
		bestEnd    = own
		unanswered = false
	)
	for _, m := range members {
		if !m.answered {
			unanswered = true
			continue
		}
		if m.longerThan(bestEnd) {
			best, bestEnd = m.id, m.logEnd
		}
	}
	if unanswered && !waitedEnough {
		return fenceWait, ""
	}
	if best != "" {
		return fenceHandOff, best
	}
	return fenceBump, ""
}

// startFence starts fencing the given leader epoch unless it's already being
// fenced.
func (s *Server) startFence(key fenceKey) {
	s.fencesMu.Lock()
	defer s.fencesMu.Unlock()
	if s.fences == nil {
		s.fences = make(map[fenceKey]struct{})
		s.fenceSlots = make(chan struct{}, maxConcurrentFences)
	}
	if _, ok := s.fences[key]; ok {
		return
	}
	s.fences[key] = struct{}{}
	s.logger.Infof("Partition [stream=%s, partition=%d] may have been led by this server in epoch %d "+
		"before it started; fencing that epoch before leading", key.stream, key.partition, key.epoch)
	s.startGoroutine(func() {
		s.fenceRestartedLeader(key)
		s.fencesMu.Lock()
		delete(s.fences, key)
		s.fencesMu.Unlock()
	})
}

// fenceRestartedLeader fences a leader epoch this server may have led before
// it started (see partition.mustFence), so it never continues that term: it
// hands the leadership off to the ISR member with the longest log, or moves to
// a new leader epoch (followers then reconcile with it). It retries until the
// partition's leader or epoch changes or the server stops.
func (s *Server) fenceRestartedLeader(key fenceKey) {
	var (
		self     = s.config.Clustering.ServerID
		started  = time.Now()
		backoff  = 100 * time.Millisecond
		lastWarn time.Time
	)
	for {
		select {
		case <-s.shutdownCh:
			return
		default:
		}
		p := s.metadata.GetPartition(key.stream, key.partition)
		if p == nil {
			return
		}
		if leader, epoch := p.GetLeader(); leader != self || epoch != key.epoch {
			return // Done (or someone else replaced this leader)
		}
		if p.LostData() {
			// Never lead it: moving to a new epoch with an empty log would
			// truncate any replica that still has its messages.
			if time.Since(lastWarn) > 30*time.Second {
				s.logger.Errorf("Partition %s is offline: this server was its only in-sync replica "+
					"and lost its data (see the %s marker in its directory)", p, lostDataMarker)
				lastWarn = time.Now()
			}
			select {
			case <-s.shutdownCh:
				return
			case <-time.After(time.Second):
			}
			continue
		}
		waitedEnough := time.Since(started) >= s.config.Clustering.ReplicaMaxLagTime
		s.fenceSlots <- struct{}{}
		done, waiting := s.tryFence(p, key, waitedEnough)
		<-s.fenceSlots
		if done {
			return
		}
		if waiting && time.Since(lastWarn) > 10*time.Second {
			s.logger.Warnf("Partition %s: waiting for every ISR member to report its log before "+
				"leading or handing off (at most %s)", p, s.config.Clustering.ReplicaMaxLagTime)
			lastWarn = time.Now()
		}
		select {
		case <-s.shutdownCh:
			return
		case <-time.After(backoff):
		}
		if backoff < time.Second {
			backoff *= 2
		}
	}
}

// tryFence makes one attempt. It returns whether the fence is done, and
// whether it's waiting for members to answer.
func (s *Server) tryFence(p *partition, key fenceKey, waitedEnough bool) (bool, bool) {
	self := s.config.Clustering.ServerID
	ownEpoch, ownEnd, ok := p.epochEnd(key.epoch)
	if !ok {
		return false, false
	}

	var (
		members []memberEnd
		mu      sync.Mutex
		wg      sync.WaitGroup
	)
	for _, id := range p.GetISR() {
		if id == self {
			continue
		}
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			m := s.probeEpochEnd(id, key)
			mu.Lock()
			members = append(members, m)
			mu.Unlock()
		}(id)
	}
	wg.Wait()

	action, candidate := decideFence(logEnd{ownEpoch, ownEnd}, members, waitedEnough)
	switch action {
	case fenceWait:
		return false, true
	case fenceBump:
		for _, m := range members {
			if !m.answered {
				s.logger.Errorf("Partition %s: ISR member %s didn't report its log within %s; leading "+
					"without it, which loses any committed messages only it has", p, m.id,
					s.config.Clustering.ReplicaMaxLagTime)
			}
		}
		candidate = self
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st := s.metadata.HandOffPartitionLeader(ctx, &proto.ChangeLeaderOp{
		Stream:              key.stream,
		Partition:           key.partition,
		Leader:              candidate,
		ExpectedLeader:      self,
		ExpectedLeaderEpoch: key.epoch,
	})
	if st != nil {
		if st.Code() == codes.FailedPrecondition {
			// The leader changed meanwhile (e.g. followers failed it over),
			// or the candidate left the ISR: the next attempt sees the
			// current state.
			s.logger.Debugf("Fencing partition %s: %s", p, st.Message())
		} else {
			s.logger.Warnf("Failed to fence partition %s, retrying: %s", p, st.Message())
		}
		return false, false
	}
	if candidate == self {
		s.logger.Infof("Partition %s moves to a new leader epoch", p)
		return true, false
	}
	s.logger.Infof("Handed off partition %s to %s, whose log has more of it", p, candidate)

	// This server lacks messages the new leader has, some possibly committed:
	// leave the ISR (while it keeps MinISR members) so a failover can't elect
	// it before it caught up. It rejoins once it has every committed message.
	newLeader, newEpoch, applied := waitForLeaderChange(ctx, p, self, key.epoch)
	if applied && p.ISRSize() > p.minISR {
		if st := s.shrinkSelf(ctx, p, newLeader, newEpoch); st != nil {
			s.logger.Warnf("Failed to leave ISR of partition %s after handing it off: %s", p, st.Message())
		}
	}
	return true, false
}

// probeEpochEnd asks an ISR member for its log end at the fenced epoch.
func (s *Server) probeEpochEnd(id string, key fenceKey) memberEnd {
	m := memberEnd{id: id}
	req, err := proto.MarshalPartitionStatusRequest(&proto.PartitionStatusRequest{
		Stream: key.stream, Partition: key.partition, LeaderEpoch: key.epoch,
	})
	if err != nil {
		return m
	}
	msg, err := s.ncRaft.Request(s.getPartitionStatusInbox(id), req, time.Second)
	if err != nil {
		return m
	}
	resp, err := proto.UnmarshalPartitionStatusResponse(msg.Data)
	if err != nil || !resp.Exists || !resp.HasEpochEnd {
		return m
	}
	m.answered, m.epoch, m.end = true, resp.Epoch, resp.EpochEnd
	return m
}
