package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/liftbridge-io/liftbridge/server/commitlog"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// expandTestLeader returns partition foo/0 led by this server ("a") with
// replica b out of the ISR, its HW at the log end (9), and b's replicator.
func expandTestLeader(t *testing.T, server *Server) (*partition, *replicator) {
	p := newFollowerPartitionWithLog(t, server)
	p.SetEpoch(2) // Real partitions are created at a Raft index
	require.NoError(t, p.SetLeader("a", 2))
	require.NoError(t, p.RemoveFromISR("b"))
	waitForPartitionHW(t, p, 9)
	p.mu.RLock()
	r := p.replicators["b"]
	p.mu.RUnlock()
	return p, r
}

func reportFetch(r *replicator, offset int64) {
	r.mu.Lock()
	r.fetched, r.lastOffset = true, offset
	r.mu.Unlock()
	r.partition.updateISRLatestOffset(r.replica, offset)
}

func appendAsLeader(t *testing.T, p *partition, n int) {
	for i := 0; i < n; i++ {
		_, err := p.log.Append([]*commitlog.Message{{Value: []byte("x"), Timestamp: 1, LeaderEpoch: 2}})
		require.NoError(t, err)
	}
	p.updateISRLatestOffset("a", p.log.NewestOffset())
}

func waitForPartitionHW(t *testing.T, p *partition, hw int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for p.log.HighWatermark() != hw {
		require.True(t, time.Now().Before(deadline), "HW %d, want %d", p.log.HighWatermark(), hw)
		time.Sleep(5 * time.Millisecond)
	}
}

func isPending(p *partition, replica string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	_, ok := p.pendingISR[replica]
	return ok
}

// Ensure a replica whose addition to the ISR the leader requested counts in
// the commit minimum until it's added (#492): the metadata leader may add it,
// making it electable, before this leader applies the addition.
func TestPendingExpandHoldsHW(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	config.Clustering.ReplicaMaxIdleWait = time.Hour
	server := runServerWithConfig(t, config)
	defer server.Stop()
	p, r := expandTestLeader(t, server)
	defer p.Close() // Before server.Stop, which waits for its goroutines

	reportFetch(r, 9)
	epoch, _, ok := p.markPendingExpand(r, true)
	require.True(t, ok)
	require.Equal(t, p.GetEpoch(), epoch)

	appendAsLeader(t, p, 3) // Log end 12
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, int64(9), p.log.HighWatermark(), "committed past a pending replica")

	reportFetch(r, 11)
	waitForPartitionHW(t, p, 11)

	// b reports 12 without waking the commit loop, then is added here: no
	// longer pending, its ISR offset starts from its report, and adding it
	// wakes the commit loop.
	r.mu.Lock()
	r.lastOffset = 12
	r.mu.Unlock()
	require.NoError(t, p.AddToISR("b"))
	require.False(t, isPending(p, "b"))
	p.mu.RLock()
	seeded := p.isr["b"].getLatestOffset()
	p.mu.RUnlock()
	require.Equal(t, int64(12), seeded)
	waitForPartitionHW(t, p, 12)
}

// Ensure a pending replica follows epoch moves while it's in sync (re-marked
// at the new epoch, proposed again right away), stops counting once it no
// longer qualifies (its old request can never apply), and that a new term
// starts with nothing pending.
func TestPendingExpandClearedByEpochAndTerm(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	config.Clustering.ReplicaMaxIdleWait = time.Hour
	server := runServerWithConfig(t, config)
	defer server.Stop()
	p, r := expandTestLeader(t, server)
	defer p.Close() // Before server.Stop, which waits for its goroutines

	reportFetch(r, 9)
	epoch, _, ok := p.markPendingExpand(r, true)
	require.True(t, ok)
	// Proposing again while pending names the same epoch, even if the
	// replica fell behind meanwhile.
	again, _, ok := p.markPendingExpand(r, false)
	require.True(t, ok)
	require.Equal(t, epoch, again)

	appendAsLeader(t, p, 2)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, int64(9), p.log.HighWatermark())

	// The epoch moves (another change applied) while b is still in sync: it
	// stays pending at the new epoch and its replicator proposes again right
	// away, naming the new epoch.
	proposed := make(chan uint64, 10)
	r.mu.Lock()
	r.expand = func(req *proto.ExpandISROp) *status.Status {
		proposed <- req.ExpectedEpoch
		return status.New(codes.FailedPrecondition, "test")
	}
	r.mu.Unlock()
	p.SetEpoch(epoch + 100)
	again, isNew, ok := p.markPendingExpand(r, false)
	require.True(t, ok)
	require.False(t, isNew)
	require.Equal(t, epoch+100, again)
	select {
	case e := <-proposed:
		require.Equal(t, epoch+100, e, "re-proposal didn't name the new epoch")
	case <-time.After(2 * time.Second):
		t.Fatal("no immediate re-proposal after the epoch moved")
	}
	require.Equal(t, int64(9), p.log.HighWatermark())

	// Once b no longer qualifies (it left the ISR again, so no fetch since),
	// the next epoch move stops counting it.
	r.removedFromISR()
	p.SetEpoch(epoch + 200)
	require.False(t, isPending(p, "b"))
	waitForPartitionHW(t, p, 11)

	reportFetch(r, 11)
	_, _, ok = p.markPendingExpand(r, true)
	require.True(t, ok)
	require.NoError(t, p.SetLeader("a", 3))
	require.False(t, isPending(p, "b"), "pending carried into a new term")
}

// Ensure a replica is marked pending only if it can be added now: this server
// leads with that replicator, the replica isn't in the ISR, and it fetched
// reporting every committed message.
func TestMarkPendingExpandRefusals(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	config.Clustering.ReplicaMaxIdleWait = time.Hour
	server := runServerWithConfig(t, config)
	defer server.Stop()
	p, r := expandTestLeader(t, server)
	defer p.Close() // Before server.Stop, which waits for its goroutines

	_, _, ok := p.markPendingExpand(r, true)
	require.False(t, ok, "never fetched")
	reportFetch(r, 8)
	_, _, ok = p.markPendingExpand(r, true)
	require.False(t, ok, "behind the HW")
	reportFetch(r, 9)
	_, _, ok = p.markPendingExpand(r, false)
	require.False(t, ok, "out of sync")
	stale := newReplicator(2, "b", p)
	stale.fetched, stale.lastOffset = true, 9
	_, _, ok = p.markPendingExpand(stale, true)
	require.False(t, ok, "replicator of another term")
	_, _, ok = p.markPendingExpand(r, true)
	require.True(t, ok)

	require.NoError(t, p.AddToISR("b"))
	_, _, ok = p.markPendingExpand(r, true)
	require.False(t, ok, "already in the ISR")
}

// Ensure an ISR expansion naming a partition epoch applies only at that epoch
// (precondition and apply), and that fenced pause/resume entries move the
// epoch so earlier requests can't apply after them.
func TestExpandExpectedEpochAndFence(t *testing.T) {
	s, p := newCommitSafetyServer(t)
	m := s.metadata
	require.Nil(t, applyTestOp(t, s, shrinkOp("b", "a", 5, true), 10))
	require.Equal(t, uint64(10), p.GetEpoch())

	stale := expandOp("b", "a", 5, true)
	stale.ExpandISROp.ExpectedEpoch = 9
	require.Error(t, m.checkExpandISRPreconditions(stale))
	_, ok := applyTestOp(t, s, stale, 11).(*opSkipped)
	require.True(t, ok)
	require.NotContains(t, p.GetISR(), "b")

	current := expandOp("b", "a", 5, true)
	current.ExpandISROp.ExpectedEpoch = 10
	require.NoError(t, m.checkExpandISRPreconditions(current))
	require.Nil(t, applyTestOp(t, s, current, 12))
	require.Contains(t, p.GetISR(), "b")

	// Fenced pause moves the epoch to the entry's index; unfenced doesn't.
	require.Nil(t, applyTestOp(t, s, &proto.RaftLog{Op: proto.Op_PAUSE_STREAM,
		PauseStreamOp: &proto.PauseStreamOp{Stream: "foo", Partitions: []int32{0}}}, 20))
	require.Equal(t, uint64(12), s.metadata.GetPartition("foo", 0).GetEpoch())
	require.Nil(t, applyTestOp(t, s, &proto.RaftLog{Op: proto.Op_PAUSE_STREAM,
		PauseStreamOp: &proto.PauseStreamOp{Stream: "foo", Partitions: []int32{0}, Fence: true}}, 21))
	require.Equal(t, uint64(21), s.metadata.GetPartition("foo", 0).GetEpoch())
}

// Ensure a fenced resume moves the epoch of the resumed (replaced) partition,
// so an ISR expansion requested before the pause can't apply after it.
func TestResumeFenceRejectsEarlierExpand(t *testing.T) {
	s, _ := newCommitSafetyServer(t)
	require.Nil(t, applyTestOp(t, s, shrinkOp("b", "a", 5, true), 10))
	require.Nil(t, applyTestOp(t, s, &proto.RaftLog{Op: proto.Op_PAUSE_STREAM,
		PauseStreamOp: &proto.PauseStreamOp{Stream: "foo", Partitions: []int32{0}, Fence: true}}, 20))
	require.Nil(t, applyTestOp(t, s, &proto.RaftLog{Op: proto.Op_RESUME_STREAM,
		ResumeStreamOp: &proto.ResumeStreamOp{Stream: "foo", Partitions: []int32{0}, Fence: true}}, 21))
	resumed := s.metadata.GetPartition("foo", 0)
	require.False(t, resumed.IsPaused())
	require.Equal(t, uint64(21), resumed.GetEpoch())

	early := expandOp("b", "a", 5, true)
	early.ExpandISROp.ExpectedEpoch = 10 // Requested before the pause
	_, ok := applyTestOp(t, s, early, 22).(*opSkipped)
	require.True(t, ok)
	require.NotContains(t, resumed.GetISR(), "b")
}

// Ensure the pause and resume requests write fenced entries.
func TestPauseResumeRequestsAreFenced(t *testing.T) {
	defer cleanupStorage(t)
	server := runServerWithConfig(t, getTestConfig("a", true, 5050))
	defer server.Stop()
	getMetadataLeader(t, 10*time.Second, server)

	st := server.metadata.CreateStream(context.Background(), &proto.CreateStreamOp{
		Stream: &proto.Stream{Name: "foo", Subject: "foo", Partitions: []*proto.Partition{{
			Stream: "foo", Subject: "foo", Id: 0, ReplicationFactor: 1,
		}}},
	})
	require.Nil(t, st)
	before := server.metadata.GetPartition("foo", 0).GetEpoch()

	require.Nil(t, server.metadata.PauseStream(context.Background(),
		&proto.PauseStreamOp{Stream: "foo", Partitions: []int32{0}}))
	paused := server.metadata.GetPartition("foo", 0).GetEpoch()
	require.Greater(t, paused, before, "pause didn't move the epoch")

	require.Nil(t, server.metadata.ResumeStream(context.Background(),
		&proto.ResumeStreamOp{Stream: "foo", Partitions: []int32{0}}))
	require.Greater(t, server.metadata.GetPartition("foo", 0).GetEpoch(), paused, "resume didn't move the epoch")
}
