package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	lift "github.com/liftbridge-io/go-liftbridge/v2"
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

// Ensure partitions start after a restart whose metadata is all covered by a
// snapshot (no entry is applied to finish the replay), and take writes.
func TestSnapshotCoveredRestartStartsPartitions(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	s1 := runServerWithConfig(t, config)
	getMetadataLeader(t, 10*time.Second, s1)
	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, client.CreateStream(context.Background(), "foo", "foo", lift.Partitions(2)))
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
	require.NoError(t, client.CreateStream(context.Background(), "foo", "foo"))
	require.NoError(t, client.CreateStream(context.Background(), "gone", "gone"))
	require.NoError(t, s1.getRaft().Snapshot().Error())
	require.NoError(t, client.DeleteStream(context.Background(), "foo"))
	require.NoError(t, client.CreateStream(context.Background(), "foo", "foo"))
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
	require.NoError(t, client.CreateStream(ctx, "gone", "gone", lift.ReplicationFactor(3)))
	require.NoError(t, client.CreateStream(ctx, "bar", "bar", lift.ReplicationFactor(3)))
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
	require.NoError(t, client.CreateStream(ctx, "bar", "bar", lift.ReplicationFactor(3)))
	require.NoError(t, client.CreateStream(ctx, "new", "new", lift.ReplicationFactor(3)))
	require.NotNil(t, getPartitionLeader(t, 10*time.Second, "bar", 0, s1, s2))
	_, err = client.Publish(ctx, "bar", []byte("recreated"), lift.AckPolicyLeader())
	require.NoError(t, err)
	leader := getMetadataLeader(t, 10*time.Second, s1, s2)
	require.NoError(t, leader.getRaft().Snapshot().Error())

	s3 = runServerWithConfig(t, s3Config)
	defer s3.Stop()
	waitForStarted(t, s3, "new", 0)
	require.NotEqual(t, "0", s3.getRaft().Stats()["last_snapshot_index"], "no snapshot installed")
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
	require.NoError(t, client.CreateStream(ctx, "bar", "bar", lift.ReplicationFactor(3)))
	waitForPartition(t, 10*time.Second, "bar", 0, servers...)
	// s3's snapshot has the first bar; its log the deletion and recreation.
	require.NoError(t, s3.getRaft().Snapshot().Error())
	require.NoError(t, client.DeleteStream(ctx, "bar"))
	require.NoError(t, client.CreateStream(ctx, "bar", "bar", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "bar", 0, 3, servers...)
	require.NoError(t, s3.Stop())
	marker := filepath.Join(s3Config.DataDir, "streams", "bar", "marker")
	require.NoError(t, os.WriteFile(marker, nil, 0o600))

	// Compact the leader's log past what s3 has.
	require.NoError(t, client.CreateStream(ctx, "other", "other"))
	leader := getMetadataLeader(t, 10*time.Second, s1, s2)
	require.NoError(t, leader.getRaft().Snapshot().Error())

	s3 = runServerWithConfig(t, s3Config)
	defer s3.Stop()
	waitForStarted(t, s3, "bar", 0)
	require.NotEqual(t, "0", s3.getRaft().Stats()["last_snapshot_index"])
	_, err = os.Stat(marker)
	require.NoError(t, err, "data of the recreated stream removed")
}
