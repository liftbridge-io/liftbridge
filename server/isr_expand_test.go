package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/liftbridge-io/liftbridge/server/commitlog"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// expandTestLeader returns partition foo/0 led by this server ("a") with
// replica b out of the ISR, its HW at the log end (9), and b's replicator.
func expandTestLeader(t *testing.T, server *Server) (*partition, *replicator) {
	p := newFollowerPartitionWithLog(t, server)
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
	r.partition.pendingProgress(r.replica)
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
	epoch, ok := p.markPendingExpand(r, true)
	require.True(t, ok)
	require.Equal(t, p.GetEpoch(), epoch)

	appendAsLeader(t, p, 3) // Log end 12
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, int64(9), p.log.HighWatermark(), "committed past a pending replica")

	reportFetch(r, 11)
	waitForPartitionHW(t, p, 11)

	// Added here: no longer pending, its ISR offset starts from its report.
	require.NoError(t, p.AddToISR("b"))
	require.False(t, isPending(p, "b"))
	p.mu.RLock()
	seeded := p.isr["b"].getLatestOffset()
	p.mu.RUnlock()
	require.Equal(t, int64(11), seeded)
}

// Ensure a pending replica stops counting once the partition's epoch passed
// the one its request named (that request can never apply), and that a new
// term starts with nothing pending.
func TestPendingExpandClearedByEpochAndTerm(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	config.Clustering.ReplicaMaxIdleWait = time.Hour
	server := runServerWithConfig(t, config)
	defer server.Stop()
	p, r := expandTestLeader(t, server)
	defer p.Close() // Before server.Stop, which waits for its goroutines

	reportFetch(r, 9)
	epoch, ok := p.markPendingExpand(r, true)
	require.True(t, ok)
	// Proposing again while pending names the same epoch, even if the
	// replica fell behind meanwhile.
	again, ok := p.markPendingExpand(r, false)
	require.True(t, ok)
	require.Equal(t, epoch, again)

	appendAsLeader(t, p, 2)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, int64(9), p.log.HighWatermark())

	p.SetEpoch(epoch + 100)
	require.False(t, isPending(p, "b"))
	waitForPartitionHW(t, p, 11)

	reportFetch(r, 11)
	_, ok = p.markPendingExpand(r, true)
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

	_, ok := p.markPendingExpand(r, true)
	require.False(t, ok, "never fetched")
	reportFetch(r, 8)
	_, ok = p.markPendingExpand(r, true)
	require.False(t, ok, "behind the HW")
	reportFetch(r, 9)
	_, ok = p.markPendingExpand(r, false)
	require.False(t, ok, "out of sync")
	stale := newReplicator(2, "b", p)
	stale.fetched, stale.lastOffset = true, 9
	_, ok = p.markPendingExpand(stale, true)
	require.False(t, ok, "replicator of another term")
	_, ok = p.markPendingExpand(r, true)
	require.True(t, ok)

	require.NoError(t, p.AddToISR("b"))
	_, ok = p.markPendingExpand(r, true)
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
