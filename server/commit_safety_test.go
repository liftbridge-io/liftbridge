package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/liftbridge-io/liftbridge/server/commitlog"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// newCommitSafetyServer returns a server (not started) whose metadata holds
// partition foo/0 with replicas a, b, c, ISR a, b, c and leader a in leader
// epoch 5. The server isn't a replica and the partition is in recovery mode,
// so leader and ISR changes only update the metadata.
func newCommitSafetyServer(t *testing.T) (*Server, *partition) {
	// Cleanups run last-registered first: close the partitions' logs, then
	// remove their storage.
	t.Cleanup(func() { cleanupStorage(t) })
	server := New(getTestConfig("z", true, 0))
	server.metadata = newMetadataAPI(server)
	t.Cleanup(func() { server.metadata.Reset() })
	_, err := server.metadata.AddStream(&proto.Stream{
		Name:    "foo",
		Subject: "foo",
		Partitions: []*proto.Partition{{
			Stream:      "foo",
			Subject:     "foo",
			Id:          0,
			Replicas:    []string{"a", "b", "c"},
			Isr:         []string{"a", "b", "c"},
			Leader:      "a",
			LeaderEpoch: 5,
			Epoch:       5,
		}},
	}, true, 5)
	require.NoError(t, err)
	p := server.metadata.GetPartition("foo", 0)
	require.NotNil(t, p)
	return server, p
}

func applyTestOp(t *testing.T, s *Server, op *proto.RaftLog, index uint64) interface{} {
	t.Helper()
	value, err := s.apply(op, index, false)
	require.NoError(t, err)
	return value
}

func shrinkOp(replica, leader string, leaderEpoch uint64, checked bool) *proto.RaftLog {
	return &proto.RaftLog{Op: proto.Op_SHRINK_ISR, ShrinkISROp: &proto.ShrinkISROp{
		Stream: "foo", Partition: 0, ReplicaToRemove: replica,
		Leader: leader, LeaderEpoch: leaderEpoch, Checked: checked,
	}}
}

func expandOp(replica, leader string, leaderEpoch uint64, checked bool) *proto.RaftLog {
	return &proto.RaftLog{Op: proto.Op_EXPAND_ISR, ExpandISROp: &proto.ExpandISROp{
		Stream: "foo", Partition: 0, ReplicaToAdd: replica,
		Leader: leader, LeaderEpoch: leaderEpoch, Checked: checked,
	}}
}

func changeLeaderOp(leader, expectedLeader string, expectedEpoch uint64) *proto.RaftLog {
	return &proto.RaftLog{Op: proto.Op_CHANGE_LEADER, ChangeLeaderOp: &proto.ChangeLeaderOp{
		Stream: "foo", Partition: 0, Leader: leader,
		ExpectedLeader: expectedLeader, ExpectedLeaderEpoch: expectedEpoch,
	}}
}

func requireLeader(t *testing.T, p *partition, leader string, epoch uint64) {
	t.Helper()
	l, e := p.GetLeader()
	require.Equal(t, leader, l)
	require.Equal(t, epoch, e)
}

// Ensure a leader change is rejected, by its precondition and when applied,
// if the candidate left the ISR after the election read it (issue #478), or if
// the leader it replaces is no longer the leader.
func TestLeaderChangeChecksISRAndExpectedLeader(t *testing.T) {
	s, p := newCommitSafetyServer(t)
	m := s.metadata

	// The election read the ISR {a, b, c} and picked b; then b is shrunk out.
	election := changeLeaderOp("b", "a", 5)
	require.NoError(t, m.checkChangeLeaderPreconditions(election))
	require.Nil(t, applyTestOp(t, s, shrinkOp("b", "a", 5, true), 10))
	require.ElementsMatch(t, []string{"a", "c"}, p.GetISR())

	require.Error(t, m.checkChangeLeaderPreconditions(election))
	skipped, ok := applyTestOp(t, s, election, 11).(*opSkipped)
	require.True(t, ok, "leader change to a replica outside the ISR was applied")
	require.Contains(t, skipped.reason, "not in the ISR")
	requireLeader(t, p, "a", 5)

	// An election started for an earlier leader epoch doesn't depose the
	// current leader.
	stale := changeLeaderOp("c", "a", 4)
	require.Error(t, m.checkChangeLeaderPreconditions(stale))
	_, ok = applyTestOp(t, s, stale, 12).(*opSkipped)
	require.True(t, ok)
	requireLeader(t, p, "a", 5)

	// A valid one applies.
	require.Nil(t, applyTestOp(t, s, changeLeaderOp("c", "a", 5), 13))
	requireLeader(t, p, "c", 13)

	// And the election itself refuses a reported leader that's no longer
	// the leader, before proposing anything.
	st := m.electNewPartitionLeader(context.Background(), "foo", 0, "a", 5, "")
	require.NotNil(t, st)
	require.Equal(t, codes.FailedPrecondition, st.Code())
}

// Ensure ISR changes are rejected, by their precondition and when applied, if
// the requesting leader is no longer the leader (a stale shrink must not
// remove the new leader from its ISR), or if the change makes no sense for
// the current ISR.
func TestISRChangesCheckLeaderAndMembership(t *testing.T) {
	s, p := newCommitSafetyServer(t)
	m := s.metadata

	// Leader a requests to shrink c out, but c becomes leader first.
	staleShrink := shrinkOp("c", "a", 5, true)
	require.NoError(t, m.checkShrinkISRPreconditions(staleShrink))
	require.Nil(t, applyTestOp(t, s, changeLeaderOp("c", "a", 5), 10))
	require.Error(t, m.checkShrinkISRPreconditions(staleShrink))
	_, ok := applyTestOp(t, s, staleShrink, 11).(*opSkipped)
	require.True(t, ok, "stale shrink applied")
	require.ElementsMatch(t, []string{"a", "b", "c"}, p.GetISR())

	// The leader can't shrink itself out, or shrink a replica not in the ISR.
	for _, op := range []*proto.RaftLog{shrinkOp("c", "c", 10, true)} {
		require.Error(t, m.checkShrinkISRPreconditions(op))
		_, ok := applyTestOp(t, s, op, 12).(*opSkipped)
		require.True(t, ok)
	}
	require.Nil(t, applyTestOp(t, s, shrinkOp("b", "c", 10, true), 13))
	notInISR := shrinkOp("b", "c", 10, true)
	require.Error(t, m.checkShrinkISRPreconditions(notInISR))
	_, ok = applyTestOp(t, s, notInISR, 14).(*opSkipped)
	require.True(t, ok)

	// Expands: not a replica, already in the ISR, or from a stale leader.
	for _, op := range []*proto.RaftLog{
		expandOp("x", "c", 10, true),
		expandOp("a", "c", 10, true),
		expandOp("b", "a", 5, true),
	} {
		require.Error(t, m.checkExpandISRPreconditions(op))
		_, ok := applyTestOp(t, s, op, 15).(*opSkipped)
		require.True(t, ok)
	}
	require.ElementsMatch(t, []string{"a", "c"}, p.GetISR())
	require.Nil(t, applyTestOp(t, s, expandOp("b", "c", 10, true), 16))
	require.ElementsMatch(t, []string{"a", "b", "c"}, p.GetISR())
}

// Ensure entries written without checks (by earlier versions) apply exactly
// as before, and that re-applying an entry already applied is a no-op without
// a skip: replaying a log or restoring a snapshot must give every server the
// same state.
func TestUncheckedEntriesApplyAsBefore(t *testing.T) {
	s, p := newCommitSafetyServer(t)

	// A stale shrink and a leader change without an expected leader apply.
	require.Nil(t, applyTestOp(t, s, shrinkOp("b", "x", 1, false), 10))
	require.ElementsMatch(t, []string{"a", "c"}, p.GetISR())
	require.Nil(t, applyTestOp(t, s, changeLeaderOp("b", "", 0), 11))
	requireLeader(t, p, "b", 11)

	// Re-applying an applied checked entry (index at or below the
	// partition's epoch) is the existing idempotent no-op.
	require.Nil(t, applyTestOp(t, s, changeLeaderOp("c", "b", 11), 12))
	requireLeader(t, p, "c", 12)
	require.Nil(t, applyTestOp(t, s, changeLeaderOp("c", "b", 11), 12))
	requireLeader(t, p, "c", 12)
}

// Ensure a new leader term counts only offsets reported in it: offsets of
// other replicas from an earlier term are reset, and the leader's own offset
// is its log end even if it was higher (issue #486).
func TestBecomeLeaderResetsReplicaOffsets(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	config.Clustering.ReplicaMaxIdleWait = time.Hour
	server := runServerWithConfig(t, config)
	defer server.Stop()

	p := newFollowerPartitionWithLog(t, server)
	defer p.Close()

	// Offsets from an earlier term: the leader recorded b at 100 and itself
	// at 50, above its log end (9).
	p.mu.Lock()
	p.isr["b"].setLatestOffset(100)
	p.isr["a"].setLatestOffset(50)
	p.mu.Unlock()

	require.NoError(t, p.SetLeader("a", 7))
	require.True(t, p.IsLeader())
	p.mu.RLock()
	b, a := p.isr["b"].getLatestOffset(), p.isr["a"].getLatestOffset()
	p.mu.RUnlock()
	require.Equal(t, int64(-1), b, "follower offset from an earlier term kept")
	require.Equal(t, int64(9), a)

	// Appending doesn't commit: b hasn't reported in this term.
	_, err := p.log.Append([]*commitlog.Message{{Value: []byte("x"), Timestamp: 1, LeaderEpoch: 7}})
	require.NoError(t, err)
	p.updateISRLatestOffset("a", p.log.NewestOffset())
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, int64(4), p.log.HighWatermark())

	// Once b reports in this term, it commits.
	p.updateISRLatestOffset("b", p.log.NewestOffset())
	deadline := time.Now().Add(5 * time.Second)
	for p.log.HighWatermark() != p.log.NewestOffset() {
		require.True(t, time.Now().Before(deadline), "HW didn't advance after b reported")
		time.Sleep(10 * time.Millisecond)
	}
}

// Ensure a checked entry whose partition was deleted after its precondition
// ran is skipped instead of failing (which panics every server).
func TestCheckedEntryForMissingPartitionSkipped(t *testing.T) {
	s, _ := newCommitSafetyServer(t)
	for _, op := range []*proto.RaftLog{
		changeLeaderOp("b", "a", 5),
		shrinkOp("b", "a", 5, true),
		expandOp("b", "a", 5, true),
	} {
		switch {
		case op.ChangeLeaderOp != nil:
			op.ChangeLeaderOp.Stream = "gone"
		case op.ShrinkISROp != nil:
			op.ShrinkISROp.Stream = "gone"
		default:
			op.ExpandISROp.Stream = "gone"
		}
		_, ok := applyTestOp(t, s, op, 10).(*opSkipped)
		require.True(t, ok)
	}
}

// Ensure a Raft snapshot holds a copy of each partition's metadata, not the
// live one, which later entries change while the snapshot is persisted.
func TestSnapshotCopiesPartitionMetadata(t *testing.T) {
	_, p := newCommitSafetyServer(t)
	cp := p.snapshotProto()
	require.NoError(t, p.RemoveFromISR("b"))
	p.SetEpoch(9)
	require.ElementsMatch(t, []string{"a", "b", "c"}, cp.Isr)
	require.Equal(t, uint64(5), cp.Epoch)
}

// Ensure a leader that isn't in its own ISR asks to be added through Raft
// rather than adding itself locally.
func TestLeaderNotInISRRequestsExpand(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	config.Clustering.ReplicaMaxIdleWait = time.Hour
	server := runServerWithConfig(t, config)
	defer server.Stop()
	getMetadataLeader(t, 10*time.Second, server)

	_, err := server.metadata.AddStream(&proto.Stream{
		Name:    "foo",
		Subject: "foo",
		Partitions: []*proto.Partition{{
			Stream: "foo", Subject: "foo", Id: 0,
			Replicas: []string{"a", "b"}, Isr: []string{"b"},
			Leader: "a", LeaderEpoch: 2, Epoch: 2,
		}},
	}, false, 2)
	require.NoError(t, err)

	deadline := time.Now().Add(10 * time.Second)
	for {
		p := server.metadata.GetPartition("foo", 0)
		if p != nil {
			isr := p.GetISR()
			if len(isr) == 2 {
				require.ElementsMatch(t, []string{"a", "b"}, isr)
				return
			}
		}
		require.True(t, time.Now().Before(deadline), "leader never added to its ISR")
		time.Sleep(50 * time.Millisecond)
	}
}
