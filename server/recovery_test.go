package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	lift "github.com/liftbridge-io/liftbridge/client/v3"
	"github.com/stretchr/testify/require"

	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// waitForStarted waits until the partition is led or followed by the server.
func waitForStarted(t *testing.T, s *Server, name string, id int32) *partition {
	deadline := time.Now().Add(10 * time.Second)
	for {
		if p := s.metadata.GetPartition(name, id); p != nil {
			p.mu.RLock()
			started := p.isLeading || p.isFollowing
			p.mu.RUnlock()
			if started {
				return p
			}
		}
		require.True(t, time.Now().Before(deadline), "partition %s/%d never started", name, id)
		time.Sleep(20 * time.Millisecond)
	}
}

// waitForSnapshotInstalled waits until the server has a snapshot (Raft records
// an installed snapshot's index only after the FSM restored it, and restoring
// already starts the partitions).
func waitForSnapshotInstalled(t *testing.T, s *Server) {
	deadline := time.Now().Add(10 * time.Second)
	for s.getRaft().Stats()["last_snapshot_index"] == "0" {
		require.True(t, time.Now().Before(deadline), "no snapshot installed")
		time.Sleep(10 * time.Millisecond)
	}
}

// Ensure partitions start after a restart whose metadata is all covered by a
// snapshot (no entry is applied to finish the replay), and take writes.
func TestSnapshotCoveredRestartStartsPartitions(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	s1 := runServerWithConfig(t, config)
	getMetadataLeader(t, 10*time.Second, s1)
	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.Partitions(2)))
	client.Close()
	require.NoError(t, s1.getRaft().Snapshot().Error())
	require.NoError(t, s1.Stop())

	s1 = runServerWithConfig(t, config)
	defer s1.Stop()
	waitForStarted(t, s1, "foo", 0)
	waitForStarted(t, s1, "foo", 1)

	client, err = lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = client.Publish(ctx, "foo", []byte("after"), lift.AckPolicyAll())
	require.NoError(t, err)
	s1.fsmMu.Lock()
	defer s1.fsmMu.Unlock()
	require.False(t, s1.recovery.active)
	require.False(t, s1.recovery.logging)
}

// Ensure a restart with entries after the snapshot replays them as recovered
// (a deleted then recreated stream keeps its data) and starts partitions.
func TestSnapshotThenEntriesRestart(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	s1 := runServerWithConfig(t, config)
	getMetadataLeader(t, 10*time.Second, s1)
	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, client.CreateStream(context.Background(), "foo"))
	require.NoError(t, client.CreateStream(context.Background(), "gone"))
	require.NoError(t, s1.getRaft().Snapshot().Error())
	require.NoError(t, client.DeleteStream(context.Background(), "foo"))
	require.NoError(t, client.CreateStream(context.Background(), "foo"))
	require.NoError(t, client.DeleteStream(context.Background(), "gone"))
	_, err = client.Publish(context.Background(), "foo", []byte("kept"), lift.AckPolicyAll())
	require.NoError(t, err)
	client.Close()
	require.NoError(t, s1.Stop())

	s1 = runServerWithConfig(t, config)
	defer s1.Stop()
	p := waitForStarted(t, s1, "foo", 0)
	require.Equal(t, int64(0), p.log.NewestOffset())
	require.Nil(t, s1.metadata.GetStream("gone"))
	_, err = os.Stat(filepath.Join(config.DataDir, "streams", "gone"))
	require.True(t, os.IsNotExist(err))
}

// Ensure a lagging server that installs a snapshot at runtime starts the
// restored partitions, and removes the data of streams the snapshot doesn't
// have or that were recreated meanwhile.
func TestRuntimeSnapshotInstallStartsPartitions(t *testing.T) {
	defer cleanupStorage(t)
	testRaftTrailingLogs = 1
	defer func() { testRaftTrailingLogs = 0 }()

	s1Config := getTestConfig("a", true, 5050)
	s1 := runServerWithConfig(t, s1Config)
	defer s1.Stop()
	s2Config := getTestConfig("b", false, 5051)
	s2 := runServerWithConfig(t, s2Config)
	defer s2.Stop()
	s3Config := getTestConfig("c", false, 5052)
	s3 := runServerWithConfig(t, s3Config)
	servers := []*Server{s1, s2, s3}
	getMetadataLeader(t, 10*time.Second, servers...)

	client, err := lift.Connect([]string{"localhost:5050", "localhost:5051"})
	require.NoError(t, err)
	defer client.Close()
	ctx := context.Background()
	require.NoError(t, client.CreateStream(ctx, "gone", lift.ReplicationFactor(3)))
	require.NoError(t, client.CreateStream(ctx, "bar", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "gone", 0, 3, servers...)
	waitForISR(t, 10*time.Second, "bar", 0, 3, servers...)
	for i := 0; i < 3; i++ {
		_, err = client.Publish(ctx, "bar", []byte("old"), lift.AckPolicyAll())
		require.NoError(t, err)
	}
	require.NoError(t, s3.Stop())

	// While s3 is down: delete one stream, recreate another, create a new
	// one, and compact the log past what s3 has.
	require.NoError(t, client.DeleteStream(ctx, "gone"))
	require.NoError(t, client.DeleteStream(ctx, "bar"))
	require.NoError(t, client.CreateStream(ctx, "bar", lift.ReplicationFactor(3)))
	require.NoError(t, client.CreateStream(ctx, "new", lift.ReplicationFactor(3)))
	require.NotNil(t, getPartitionLeader(t, 10*time.Second, "bar", 0, s1, s2))
	_, err = client.Publish(ctx, "bar", []byte("recreated"), lift.AckPolicyLeader())
	require.NoError(t, err)
	// Compact both logs: whichever leads when s3 returns must send a
	// snapshot.
	waitForPartition(t, 10*time.Second, "new", 0, s1, s2)
	require.NoError(t, s1.getRaft().Snapshot().Error())
	require.NoError(t, s2.getRaft().Snapshot().Error())

	s3 = runServerWithConfig(t, s3Config)
	defer s3.Stop()
	waitForStarted(t, s3, "new", 0)
	waitForSnapshotInstalled(t, s3)
	p := waitForStarted(t, s3, "bar", 0)
	_, err = os.Stat(filepath.Join(s3Config.DataDir, "streams", "gone"))
	require.True(t, os.IsNotExist(err), "data of a deleted stream kept")

	// s3's copy of bar is the recreated stream's (one message), not the old
	// one's.
	deadline := time.Now().Add(10 * time.Second)
	for p.log.NewestOffset() != 0 {
		require.True(t, time.Now().Before(deadline), "bar on s3 has offset %d", p.log.NewestOffset())
		time.Sleep(20 * time.Millisecond)
	}
	s3.fsmMu.Lock()
	defer s3.fsmMu.Unlock()
	require.False(t, s3.recovery.active)
}

// Ensure replay counts as done, without an applied entry finishing it, only
// once the FSM applied every queued command and every recorded entry was
// applied or truncated.
func TestRecoveryCaughtUp(t *testing.T) {
	store := raft.NewInmemStore()
	logs := []*raft.Log{
		{Index: 1, Term: 1, Type: raft.LogConfiguration},
		{Index: 2, Term: 1, Type: raft.LogCommand},
		{Index: 3, Term: 1, Type: raft.LogCommand},
		{Index: 4, Term: 2, Type: raft.LogNoop},
		{Index: 5, Term: 2, Type: raft.LogCommand},
	}
	require.NoError(t, store.StoreLogs(logs))
	recorded := []recoveryEntry{{2, 1}, {3, 1}}

	for _, tc := range []struct {
		name         string
		applied      uint64
		appliedIndex uint64
		entries      []recoveryEntry
		done         bool
	}{
		{"recorded entry still to apply", 2, 2, recorded, false},
		{"command queued to the FSM", 1, 3, recorded, false},
		{"all recorded applied", 3, 3, recorded, true},
		{"only non-commands after applied", 3, 4, recorded, true},
		{"new command queued after recorded", 3, 5, recorded, false},
		{"recorded entry truncated", 1, 1, []recoveryEntry{{2, 1}, {6, 1}, {7, 1}}, false},
		{"recorded tail gone", 3, 4, []recoveryEntry{{6, 1}, {7, 1}}, true},
		{"recorded tail replaced (other term)", 3, 4, []recoveryEntry{{5, 1}}, true},
		{"recorded entry present, not committed", 3, 4, []recoveryEntry{{5, 2}}, false},
		{"nothing recorded", 0, 1, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &recoveryState{applied: tc.applied, entries: tc.entries}
			require.Equal(t, tc.done, r.caughtUp(tc.appliedIndex, store))
		})
	}
}

// Ensure snapshots leave out streams deleted by replayed entries (deletion
// waits for recovery to finish).
func TestSnapshotExcludesTombstonedStreams(t *testing.T) {
	s, _ := newCommitSafetyServer(t)
	_, err := s.metadata.AddStream(&proto.Stream{
		Name: "bar", Subject: "bar",
		Partitions: []*proto.Partition{{Stream: "bar", Subject: "bar", Replicas: []string{"a"},
			Isr: []string{"a"}, Leader: "a", LeaderEpoch: 1, Epoch: 1}},
	}, true, 1)
	require.NoError(t, err)
	s.metadata.GetStream("bar").Tombstone()

	snap, err := s.Snapshot()
	require.NoError(t, err)
	streams := snap.(*fsmSnapshot).Streams
	require.Len(t, streams, 1)
	require.Equal(t, "foo", streams[0].Name)
}

// Ensure a snapshot installed while the server is still replaying the
// metadata it started with doesn't remove the data of a stream deleted and
// recreated before the server stopped: metadata then lags the data on disk
// (the replay hasn't reached the recreation), so it compares with every
// incarnation the data may be of.
func TestSnapshotInstallDuringReplayKeepsRecreatedStream(t *testing.T) {
	defer cleanupStorage(t)
	testRaftTrailingLogs = 1
	defer func() { testRaftTrailingLogs = 0 }()

	s1Config := getTestConfig("a", true, 5050)
	s1 := runServerWithConfig(t, s1Config)
	defer s1.Stop()
	s2Config := getTestConfig("b", false, 5051)
	s2 := runServerWithConfig(t, s2Config)
	defer s2.Stop()
	s3Config := getTestConfig("c", false, 5052)
	s3 := runServerWithConfig(t, s3Config)
	servers := []*Server{s1, s2, s3}
	getMetadataLeader(t, 10*time.Second, servers...)

	client, err := lift.Connect([]string{"localhost:5050", "localhost:5051"})
	require.NoError(t, err)
	defer client.Close()
	ctx := context.Background()
	require.NoError(t, client.CreateStream(ctx, "bar", lift.ReplicationFactor(3)))
	waitForPartition(t, 10*time.Second, "bar", 0, servers...)
	// s3's snapshot has the first bar; its log the deletion and recreation.
	require.NoError(t, s3.getRaft().Snapshot().Error())
	require.NoError(t, client.DeleteStream(ctx, "bar"))
	require.NoError(t, client.CreateStream(ctx, "bar", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "bar", 0, 3, servers...)
	require.NoError(t, s3.Stop())
	marker := filepath.Join(s3Config.DataDir, "streams", "bar", "marker")
	require.NoError(t, os.WriteFile(marker, nil, 0o600))

	// Compact both logs past what s3 has: whichever leads when s3 returns
	// must send a snapshot.
	require.NoError(t, client.CreateStream(ctx, "other"))
	waitForPartition(t, 10*time.Second, "other", 0, s1, s2)
	require.NoError(t, s1.getRaft().Snapshot().Error())
	require.NoError(t, s2.getRaft().Snapshot().Error())

	s3 = runServerWithConfig(t, s3Config)
	defer s3.Stop()
	waitForStarted(t, s3, "bar", 0)
	waitForSnapshotInstalled(t, s3)
	_, err = os.Stat(marker)
	require.NoError(t, err, "data of the recreated stream removed")
}

// createStreamLog returns a Raft command entry creating a stream this server
// ("z") doesn't replicate.
func createStreamLog(t *testing.T, name string, index, term uint64) *raft.Log {
	data, err := (&proto.RaftLog{Op: proto.Op_CREATE_STREAM, CreateStreamOp: &proto.CreateStreamOp{
		Stream: &proto.Stream{Name: name, Subject: name, CreationTimestamp: 1, Partitions: []*proto.Partition{{
			Stream: name, Subject: name, Replicas: []string{"a"}, Isr: []string{"a"}, Leader: "a"}}},
	}}).Marshal()
	require.NoError(t, err)
	return &raft.Log{Index: index, Term: term, Type: raft.LogCommand, Data: data}
}

// Ensure entries recorded at startup are replayed as recovered and the last
// one finishes replay, while an entry that isn't recorded (it replaced the
// recorded tail) finishes replay before it's applied, as a new entry.
func TestApplyReplaysOnlyRecordedEntries(t *testing.T) {
	s, _ := newCommitSafetyServer(t)
	s.recovery = recoveryState{active: true, recorded: true, until: 12,
		entries: []recoveryEntry{{10, 1}, {11, 1}, {12, 1}}}

	s.Apply(createStreamLog(t, "r1", 10, 1))
	require.True(t, s.recovery.active)
	require.True(t, s.metadata.GetPartition("r1", 0).recovered)

	// Index 11 was overwritten in term 2: everything from it on is new.
	s.Apply(createStreamLog(t, "n1", 11, 2))
	require.False(t, s.recovery.active)
	require.False(t, s.metadata.GetPartition("n1", 0).recovered)
	require.False(t, s.metadata.GetPartition("r1", 0).recovered, "recovered partition not started")

	// The last recorded entry finishes replay once applied.
	s.recovery = recoveryState{active: true, recorded: true, until: 21,
		entries: []recoveryEntry{{20, 1}, {21, 1}}}
	s.Apply(createStreamLog(t, "r2", 20, 1))
	require.True(t, s.recovery.active)
	s.Apply(createStreamLog(t, "r3", 21, 1))
	require.False(t, s.recovery.active)
	require.False(t, s.metadata.GetPartition("r2", 0).recovered)
	require.False(t, s.metadata.GetPartition("r3", 0).recovered)
}

// Ensure no snapshot is taken mid-replay (deletions are pending).
func TestSnapshotRefusedDuringReplay(t *testing.T) {
	s, _ := newCommitSafetyServer(t)
	s.recovery.active = true
	_, err := s.Snapshot()
	require.Error(t, err)
	s.recovery.active = false
	_, err = s.Snapshot()
	require.NoError(t, err)
}

// Ensure installing a snapshot again after a failed attempt (metadata lost or
// partial) keeps the data of the snapshot's streams.
func TestSnapshotInstallRetryKeepsData(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	s1 := runServerWithConfig(t, config)
	defer s1.Stop()
	getMetadataLeader(t, 10*time.Second, s1)
	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, client.CreateStream(context.Background(), "foo"))
	_, err = client.Publish(context.Background(), "foo", []byte("m"), lift.AckPolicyAll())
	require.NoError(t, err)
	client.Close()

	snap, err := s1.Snapshot()
	require.NoError(t, err)
	s1.fsmMu.Lock()
	require.NoError(t, s1.metadata.Reset()) // As a failed attempt leaves it
	require.NoError(t, s1.installSnapshot(snap.(*fsmSnapshot).MetadataSnapshot))
	s1.fsmMu.Unlock()
	require.Equal(t, int64(0), s1.metadata.GetPartition("foo", 0).log.NewestOffset())
}

// Ensure a restart removes stream data that doesn't belong to the metadata:
// data of another incarnation of a stream is reset, and directories of
// streams that don't exist are removed. A new stream doesn't reuse data of
// another incarnation either.
func TestRestartReconcilesStreamData(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	s1 := runServerWithConfig(t, config)
	getMetadataLeader(t, 10*time.Second, s1)
	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, client.CreateStream(context.Background(), "foo"))
	require.NoError(t, client.CreateStream(context.Background(), "keep"))
	for _, name := range []string{"foo", "keep"} {
		_, err = client.Publish(context.Background(), name, []byte("m"), lift.AckPolicyAll())
		require.NoError(t, err)
	}
	client.Close()
	require.NoError(t, s1.Stop())

	streams := filepath.Join(config.DataDir, "streams")
	require.NoError(t, writeStreamMarker(filepath.Join(streams, "foo"), 42)) // Another incarnation
	require.NoError(t, os.MkdirAll(filepath.Join(streams, "orphan", "0"), 0o755))
	require.NoError(t, writeStreamMarker(filepath.Join(streams, "bar"), 42))
	require.NoError(t, os.WriteFile(filepath.Join(streams, "bar", "junk"), nil, 0o600))

	s1 = runServerWithConfig(t, config)
	defer s1.Stop()
	waitForStarted(t, s1, "foo", 0)
	require.Equal(t, int64(-1), s1.metadata.GetPartition("foo", 0).log.NewestOffset())
	require.Equal(t, int64(0), waitForStarted(t, s1, "keep", 0).log.NewestOffset())
	_, err = os.Stat(filepath.Join(streams, "orphan"))
	require.True(t, os.IsNotExist(err), "orphan kept")
	ts, ok, err := readStreamMarker(filepath.Join(streams, "foo"))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, creationTimestamp(s1.metadata.GetStream("foo")), ts)

	// bar's directory is gone after the restart (not a stream); recreate it
	// as left by a failure, then create the stream.
	require.NoError(t, writeStreamMarker(filepath.Join(streams, "bar"), 42))
	require.NoError(t, os.WriteFile(filepath.Join(streams, "bar", "junk"), nil, 0o600))
	client, err = lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "bar"))
	_, err = os.Stat(filepath.Join(streams, "bar", "junk"))
	require.True(t, os.IsNotExist(err), "new stream reused another incarnation's data")
}

// Ensure consumer groups end up the same whether stream deletions are applied
// live or replayed (which only tombstones the stream until recovery finishes).
func TestReplayedStreamDeletionMatchesLive(t *testing.T) {
	createStream := func(name string) *proto.RaftLog {
		return &proto.RaftLog{Op: proto.Op_CREATE_STREAM, CreateStreamOp: &proto.CreateStreamOp{
			Stream: &proto.Stream{Name: name, Subject: name, Partitions: []*proto.Partition{{
				Stream: name, Subject: name, Replicas: []string{"a"}, Isr: []string{"a"}, Leader: "a"}}},
		}}
	}
	deleteStream := func(name string) *proto.RaftLog {
		return &proto.RaftLog{Op: proto.Op_DELETE_STREAM, DeleteStreamOp: &proto.DeleteStreamOp{Stream: name}}
	}
	join := func(consumer string, streams ...string) *proto.RaftLog {
		return &proto.RaftLog{Op: proto.Op_JOIN_CONSUMER_GROUP, JoinConsumerGroupOp: &proto.JoinConsumerGroupOp{
			GroupId: "group", ConsumerId: consumer, Streams: streams}}
	}

	for _, tc := range []struct {
		name    string
		entries []*proto.RaftLog // Applied from index 10
		epoch   uint64
		members map[string][]string
	}{
		{"deleted", []*proto.RaftLog{deleteStream("foo")},
			10, map[string][]string{"c1": {"bar"}}},
		{"deleted before a join", []*proto.RaftLog{deleteStream("foo"), join("c2", "bar")},
			11, map[string][]string{"c1": {"bar"}, "c2": {"bar"}}},
		{"joined after deletion naming it", []*proto.RaftLog{deleteStream("foo"), join("c2", "foo", "bar")},
			11, map[string][]string{"c1": {"bar"}, "c2": {"foo", "bar"}}},
		{"deleted and recreated, not rejoined", []*proto.RaftLog{deleteStream("foo"), createStream("foo")},
			10, map[string][]string{"c1": {"bar"}}},
		{"deleted and recreated", []*proto.RaftLog{deleteStream("foo"), createStream("foo"), join("c2", "foo")},
			12, map[string][]string{"c1": {"bar"}, "c2": {"foo"}}},
	} {
		for _, replayed := range []bool{false, true} {
			mode := "live"
			if replayed {
				mode = "replayed"
			}
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				s, _ := newCommitSafetyServer(t)
				apply := func(op *proto.RaftLog, index uint64) {
					_, err := s.apply(op, index, replayed)
					require.NoError(t, err)
				}
				apply(createStream("bar"), 6)
				apply(&proto.RaftLog{Op: proto.Op_CREATE_CONSUMER_GROUP,
					CreateConsumerGroupOp: &proto.CreateConsumerGroupOp{
						ConsumerGroup: &proto.ConsumerGroup{Id: "group", Coordinator: "a"}}}, 7)
				apply(join("c1", "foo", "bar"), 8)

				for i, op := range tc.entries {
					apply(op, uint64(10+i))
				}
				group := s.metadata.GetConsumerGroup("group")
				check := func() {
					_, epoch := group.GetCoordinator()
					require.Equal(t, tc.epoch, epoch)
					members := group.GetMembers()
					require.Len(t, members, len(tc.members))
					for consumer, streams := range tc.members {
						require.ElementsMatch(t, streams, members[consumer])
					}
				}
				check()

				if replayed {
					_, _, err := s.finishedRecovery(false)
					require.NoError(t, err)
				}
				// Finishing recovery only deletes data.
				check()
			})
		}
	}
}
