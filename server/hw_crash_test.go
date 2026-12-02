package server

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
)

// rewindHWCheckpoints rewrites the HW checkpoint of every partition of stream
// under dataDir to hw, as if the server had been killed before checkpointing
// a commit (the checkpoint is written every few seconds).
func rewindHWCheckpoints(t *testing.T, dataDir, stream string, hw string) {
	n := 0
	err := filepath.Walk(dataDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.Name() == "replication-offset-checkpoint" && filepath.Base(filepath.Dir(filepath.Dir(path))) == stream {
			n++
			return os.WriteFile(path, []byte(hw), 0o644)
		}
		return nil
	})
	require.NoError(t, err)
	require.NotZero(t, n, "no HW checkpoint found for stream %s", stream)
}

// Ensure a cursor committed just before a crash (no HW checkpoint written
// since) is still read back after a restart (#532).
func TestCursorSurvivesCrashBeforeHWCheckpoint(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	config.CursorsStream.Partitions = 1
	s := runServerWithConfig(t, config)
	getMetadataLeader(t, 10*time.Second, s)

	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, client.CreateStream(context.Background(), "foo"))
	require.NoError(t, client.SetCursor(context.Background(), "abc", "foo", 0, 5))
	client.Close()
	s.Stop()

	rewindHWCheckpoints(t, config.DataDir, "__cursors", "-1")

	s = runServerWithConfig(t, config)
	defer s.Stop()
	getMetadataLeader(t, 10*time.Second, s)
	client, err = lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var offset int64
	require.Eventually(t, func() bool {
		offset, err = client.FetchCursor(ctx, "abc", "foo", 0)
		return err == nil
	}, 10*time.Second, 100*time.Millisecond, "FetchCursor kept failing: %v", err)
	require.Equal(t, int64(5), offset)
}

// Ensure a message acked on a single-replica partition just before a crash is
// readable after a restart, without waiting for another publish.
func TestAckedMessageReadableAfterCrashBeforeHWCheckpoint(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	s := runServerWithConfig(t, config)
	getMetadataLeader(t, 10*time.Second, s)

	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, client.CreateStream(context.Background(), "foo"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		_, err = client.Publish(ctx, "foo", []byte("m"), lift.AckPolicyAll())
		require.NoError(t, err)
	}
	client.Close()
	s.Stop()

	rewindHWCheckpoints(t, config.DataDir, "foo", "0")

	s = runServerWithConfig(t, config)
	defer s.Stop()
	getMetadataLeader(t, 10*time.Second, s)
	client, err = lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()

	require.Eventually(t, func() bool {
		meta, err := client.FetchPartitionMetadata(context.Background(), "foo", 0)
		return err == nil && meta.HighWatermark() == 2
	}, 10*time.Second, 100*time.Millisecond, "HW never came back to the last acked offset")
}

// Ensure cursors keep working after the cursors partition pauses when idle:
// reading or writing a cursor resumes it, and a read of a paused partition
// isn't rejected before the resume.
func TestCursorAfterAutoPause(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	config.CursorsStream.Partitions = 1
	config.CursorsStream.AutoPauseTime = time.Second
	s := runServerWithConfig(t, config)
	defer s.Stop()
	getMetadataLeader(t, 10*time.Second, s)

	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo"))
	require.NoError(t, client.SetCursor(context.Background(), "abc", "foo", 0, 5))

	paused := func() bool {
		p := s.metadata.GetPartition(cursorsStream, 0)
		return p != nil && p.IsPaused()
	}
	require.Eventually(t, paused, 10*time.Second, 50*time.Millisecond, "cursors partition never paused")
	// Uncached read of a paused partition.
	s.cursors.PartitionLeaderChanged()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	offset, err := client.FetchCursor(ctx, "abc", "foo", 0)
	require.NoError(t, err)
	require.Equal(t, int64(5), offset)

	require.Eventually(t, paused, 10*time.Second, 50*time.Millisecond, "cursors partition never paused again")
	require.NoError(t, client.SetCursor(ctx, "abc", "foo", 0, 8))
	offset, err = client.FetchCursor(ctx, "abc", "foo", 0)
	require.NoError(t, err)
	require.Equal(t, int64(8), offset)
}

// Ensure a new cursor partition leader whose HW is behind the previous
// leader's (it hadn't learned the last commit when the leader died) never
// serves or caches an older cursor: it waits until its term's log is
// committed.
func TestCursorAfterFailoverWithLaggingHW(t *testing.T) {
	defer cleanupStorage(t)

	ports := map[string]int{"a": 5050, "b": 5051, "c": 5052}
	var servers []*Server
	for _, id := range []string{"a", "b", "c"} {
		cfg := getTestConfig(id, id == "a", ports[id])
		cfg.CursorsStream.Partitions = 0
		cfg.Clustering.ReplicaMaxLagTime = 2 * time.Second
		servers = append(servers, runServerWithConfig(t, cfg))
	}
	defer func() {
		for _, s := range servers {
			s.Stop()
		}
	}()
	ml := getMetadataLeader(t, 10*time.Second, servers...)
	require.Eventually(t, func() bool {
		ids, err := ml.metadata.getClusterServerIDs()
		return err == nil && len(ids) == 3
	}, 10*time.Second, 50*time.Millisecond)
	for _, s := range servers {
		s.config.CursorsStream.Partitions = 1
	}
	require.NoError(t, ml.cursors.Initialize())

	client, err := lift.Connect([]string{"localhost:5050", "localhost:5051", "localhost:5052"})
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo"))
	waitForPartition(t, 10*time.Second, cursorsStream, 0, servers...)
	leader := getPartitionLeader(t, 10*time.Second, cursorsStream, 0, servers...)
	require.NoError(t, client.SetCursor(context.Background(), "warm", "foo", 0, 1))
	lp := leader.metadata.GetPartition(cursorsStream, 0)
	require.Eventually(t, func() bool {
		for _, s := range servers {
			p := s.metadata.GetPartition(cursorsStream, 0)
			if p.log.HighWatermark() != lp.log.NewestOffset() || len(p.GetISR()) != 3 {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond, "replicas never caught up")

	require.NoError(t, client.SetCursor(context.Background(), "abc", "foo", 0, 5))
	var followers []*Server
	for _, s := range servers {
		if s != leader {
			followers = append(followers, s)
		}
	}
	require.Eventually(t, func() bool {
		for _, s := range followers {
			p := s.metadata.GetPartition(cursorsStream, 0)
			if p.log.NewestOffset() != lp.log.NewestOffset() {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond, "followers never replicated the cursor")
	leader.Stop()
	// The followers haven't learned the HW of the last commit (the leader
	// died right after acking it).
	for _, s := range followers {
		p := s.metadata.GetPartition(cursorsStream, 0)
		p.log.OverrideHighWatermark(p.log.NewestOffset() - 1)
	}

	newLeader := getPartitionLeader(t, 40*time.Second, cursorsStream, 0, followers...)
	require.Eventually(t, func() bool { return newLeader.metadata.GetPartition(cursorsStream, 0).IsLeader() },
		10*time.Second, 10*time.Millisecond)
	nc, err := lift.Connect([]string{fmt.Sprintf("localhost:%d", ports[newLeader.config.Clustering.ServerID])})
	require.NoError(t, err)
	defer nc.Close()

	// Every answer is the committed cursor or an error, never an older one.
	deadline := time.Now().Add(15 * time.Second)
	got := false
	for time.Now().Before(deadline) && !got {
		offset, err := nc.FetchCursor(context.Background(), "abc", "foo", 0)
		if err == nil {
			require.Equal(t, int64(5), offset, "a new leader served an older cursor")
			got = true
		}
	}
	require.True(t, got, "the new leader never served the cursor")
	offset, err := nc.FetchCursor(context.Background(), "abc", "foo", 0)
	require.NoError(t, err)
	require.Equal(t, int64(5), offset)
}

// Ensure a subscriber to a readonly single-replica partition gets every
// message and the end of the partition after a crash before the HW
// checkpoint (a readonly partition takes no publishes that would raise its HW).
func TestReadonlyEndAfterCrashBeforeHWCheckpoint(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	s := runServerWithConfig(t, config)
	getMetadataLeader(t, 10*time.Second, s)

	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, client.CreateStream(context.Background(), "foo"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		_, err = client.Publish(ctx, "foo", []byte("m"), lift.AckPolicyAll())
		require.NoError(t, err)
	}
	require.NoError(t, client.SetStreamReadonly(context.Background(), "foo"))
	client.Close()
	s.Stop()

	rewindHWCheckpoints(t, config.DataDir, "foo", "0")

	s = runServerWithConfig(t, config)
	defer s.Stop()
	getMetadataLeader(t, 10*time.Second, s)
	client, err = lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()

	var got []int64
	end := make(chan error, 1)
	require.Eventually(t, func() bool {
		return client.Subscribe(context.Background(), "foo", func(msg *lift.Message, err error) {
			if err != nil {
				end <- err
				return
			}
			got = append(got, msg.Offset())
		}, lift.StartAtEarliestReceived()) == nil
	}, 10*time.Second, 100*time.Millisecond)
	select {
	case err := <-end:
		require.ErrorIs(t, err, lift.ErrReadonlyPartition)
	case <-time.After(5 * time.Second):
		t.Fatal("the subscription never reached the end of the readonly partition")
	}
	require.Equal(t, []int64{0, 1, 2}, got)
}
