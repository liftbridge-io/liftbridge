package server

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc/codes"

	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// fenceKey identifies a partition leader epoch being fenced by this server.
// Partition objects are replaced (resume, restore), so the fence looks the
// partition up each time.
type fenceKey struct {
	stream    string
	partition int32
	epoch     uint64
}

// memberEnd is what an ISR member reported about the fenced epoch.
type memberEnd struct {
	id       string
	answered bool // It answered with the epoch's end
	epoch    uint64
	end      int64
}

// fenceAction is what fencing a restarted leader's epoch does next.
type fenceAction int

const (
	fenceWait    fenceAction = iota // Retry later
	fenceHandOff                    // Hand off to the member with the longest log
	fenceBump                       // Lead in a new leader epoch
)

// decideFence decides how to fence leader epoch e, given this server's end of
// that epoch, whether its HW is past its log end (it lost messages it had
// committed), and what the other ISR members reported. A member that has the
// epoch with a longer end has messages this server lost: it takes over. If
// none does, this server leads in a new epoch, unless it lost committed
// messages and some member didn't answer (that member may have them).
func decideFence(e uint64, ownEnd int64, lostCommitted bool, members []memberEnd) (fenceAction, string) {
	var (
		best       string
		bestEnd    = ownEnd
		unanswered = false
	)
	for _, m := range members {
		if !m.answered {
			unanswered = true
			continue
		}
		if m.epoch == e && m.end > bestEnd {
			best, bestEnd = m.id, m.end
		}
	}
	if best != "" {
		return fenceHandOff, best
	}
	if lostCommitted && unanswered {
		return fenceWait, ""
	}
	return fenceBump, ""
}

// fenceRestartedLeader fences a leader epoch this server may have led before
// it started (see partition.mustFence), so it never continues that term: it
// hands the leadership off to an ISR member whose log has more of the epoch,
// or moves to a new leader epoch (followers then reconcile with it). It
// retries until the partition's leader or epoch changes or the server stops.
func (s *Server) fenceRestartedLeader(key fenceKey) {
	self := s.config.Clustering.ServerID
	backoff := 100 * time.Millisecond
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
		if s.tryFence(p, key) {
			return
		}
		select {
		case <-s.shutdownCh:
			return
		case <-time.After(backoff):
		}
		if backoff < 2*time.Second {
			backoff *= 2
		}
	}
}

// tryFence makes one attempt; it returns true when the fence is done.
func (s *Server) tryFence(p *partition, key fenceKey) bool {
	self := s.config.Clustering.ServerID
	_, ownEnd, ok := p.epochEnd(key.epoch)
	if !ok {
		return false
	}
	lostCommitted := p.log.HighWatermark() > p.log.NewestOffset()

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

	action, candidate := decideFence(key.epoch, ownEnd, lostCommitted, members)
	switch action {
	case fenceWait:
		s.logger.Warnf("Partition %s lost committed messages and some ISR members didn't answer; "+
			"waiting before leading", p)
		return false
	case fenceBump:
		if lostCommitted {
			// Nobody has more: what's past the log end is gone.
			p.log.OverrideHighWatermark(p.log.NewestOffset())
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
	if st == nil {
		if candidate == self {
			s.logger.Infof("Partition %s moves to a new leader epoch", p)
		} else {
			s.logger.Infof("Handed off partition %s to %s, whose log has more of epoch %d",
				p, candidate, key.epoch)
		}
		return true
	}
	if st.Code() == codes.FailedPrecondition {
		// The leader changed meanwhile (e.g. followers failed it over), or the
		// candidate left the ISR: the next attempt sees the current state.
		s.logger.Debugf("Fencing partition %s: %s", p, st.Message())
	} else {
		s.logger.Warnf("Failed to fence partition %s, retrying: %s", p, st.Message())
	}
	return false
}

// probeEpochEnd asks an ISR member for its end of the fenced epoch.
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
