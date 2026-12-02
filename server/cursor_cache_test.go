package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
)

// a SetCursor whose publish fails but later commits leaves a stale cached
// value, after a GetCursor in between.
func TestCursorCacheFailedSetCommitsLater(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	config.CursorsStream.Partitions = 1
	s := runServerWithConfig(t, config)
	defer s.Stop()
	getMetadataLeader(t, 10*time.Second, s)

	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo"))
	require.NoError(t, client.SetCursor(context.Background(), "abc", "foo", 0, 1))

	p := s.metadata.GetPartition(cursorsStream, 0)
	// Block commits (as a stalled ISR follower would).
	p.mu.Lock()
	p.minISR = 2
	p.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	err = client.SetCursor(ctx, "abc", "foo", 0, 2)
	cancel()
	require.Error(t, err)
	t.Logf("SetCursor err: %v", err)

	// A read now sees the committed value 1 and caches it.
	off, err := client.FetchCursor(context.Background(), "abc", "foo", 0)
	require.NoError(t, err)
	require.Equal(t, int64(1), off)

	// The failed write commits (follower catches up / leaves the ISR).
	p.mu.Lock()
	p.minISR = 1
	p.mu.Unlock()
	require.NoError(t, client.SetCursor(context.Background(), "other", "foo", 0, 9))
	require.Eventually(t, func() bool { return p.log.HighWatermark() == p.log.NewestOffset() },
		5*time.Second, 10*time.Millisecond)

	// The log now says 2 for abc.
	s.cursors.disableCache = true
	fromLog, err := client.FetchCursor(context.Background(), "abc", "foo", 0)
	require.NoError(t, err)
	s.cursors.disableCache = false
	cached, err := client.FetchCursor(context.Background(), "abc", "foo", 0)
	require.NoError(t, err)
	t.Logf("log=%d cached=%d", fromLog, cached)
	require.Equal(t, fromLog, cached, "cache disagrees with the log")
}

// concurrent SetCursor/GetCursor with purges: a fetch that starts after a
// SetCursor returned must never see an older value.
func TestCursorCacheConcurrentSetGetPurge(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	config.CursorsStream.Partitions = 1
	s := runServerWithConfig(t, config)
	defer s.Stop()
	getMetadataLeader(t, 10*time.Second, s)

	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo"))

	var committed int64 = -1
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := int64(0); i < 300; i++ {
			if err := client.SetCursor(context.Background(), "abc", "foo", 0, i); err != nil {
				t.Errorf("SetCursor: %v", err)
				return
			}
			atomic.StoreInt64(&committed, i)
		}
		close(stop)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			s.cursors.PartitionLeaderChanged()
			time.Sleep(time.Millisecond)
		}
	}()
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				before := atomic.LoadInt64(&committed)
				off, err := client.FetchCursor(context.Background(), "abc", "foo", 0)
				if err != nil {
					t.Errorf("FetchCursor: %v", err)
					return
				}
				if off < before {
					t.Errorf("FetchCursor returned %d after %d was committed", off, before)
					return
				}
			}
		}()
	}
	wg.Wait()
	off, err := client.FetchCursor(context.Background(), "abc", "foo", 0)
	require.NoError(t, err)
	require.Equal(t, int64(299), off)
}

// repeated auto-pause/resume with a small pause time.
func TestCursorRepeatedPauseResume(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	config.CursorsStream.Partitions = 1
	config.CursorsStream.AutoPauseTime = 100 * time.Millisecond
	s := runServerWithConfig(t, config)
	defer s.Stop()
	getMetadataLeader(t, 10*time.Second, s)

	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo"))

	errs := 0
	for i := int64(0); i < 20; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		// A publish that lands as a just-resumed partition auto-pauses is
		// lost (#564): retry it, this test is about reading cursors.
		require.Eventually(t, func() bool {
			sctx, scancel := context.WithTimeout(ctx, 2*time.Second)
			defer scancel()
			return client.SetCursor(sctx, "abc", "foo", 0, i) == nil
		}, 15*time.Second, 10*time.Millisecond, "SetCursor kept failing")
		time.Sleep(time.Duration(50+10*i) * time.Millisecond)
		s.cursors.PartitionLeaderChanged() // force a log read
		off, err := client.FetchCursor(ctx, "abc", "foo", 0)
		cancel()
		if err != nil {
			t.Logf("iter %d FetchCursor: %v", i, err)
			errs++
			continue
		}
		require.Equal(t, i, off)
	}
	require.Zero(t, errs)
}

// graceful (handoff) stop of the cursor partition leader: how long is
// FetchCursor unavailable on the new leader, with default lag settings?
func TestCursorAfterGracefulHandoff(t *testing.T) {
	defer cleanupStorage(t)

	ports := map[string]int{"a": 5050, "b": 5051, "c": 5052}
	var servers []*Server
	for _, id := range []string{"a", "b", "c"} {
		cfg := getTestConfig(id, id == "a", ports[id])
		cfg.CursorsStream.Partitions = 0
		cfg.Clustering.ShutdownHandoffTimeout = 5 * time.Second
		servers = append(servers, runServerWithConfig(t, cfg))
	}
	stopped := map[*Server]bool{}
	defer func() {
		for _, s := range servers {
			if !stopped[s] {
				s.Stop()
			}
		}
	}()
	ml := getMetadataLeader(t, 10*time.Second, servers...)
	require.Eventually(t, func() bool {
		ids, err := ml.metadata.getClusterServerIDs()
		return err == nil && len(ids) == 3
	}, 10*time.Second, 50*time.Millisecond)
	for _, s := range servers {
		s.config.CursorsStream.Partitions = 1
		s.config.CursorsStream.ReplicationFactor = 3
	}
	require.NoError(t, ml.cursors.Initialize())

	client, err := lift.Connect([]string{"localhost:5050", "localhost:5051", "localhost:5052"})
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo"))
	waitForPartition(t, 10*time.Second, cursorsStream, 0, servers...)
	leader := getPartitionLeader(t, 10*time.Second, cursorsStream, 0, servers...)
	require.Eventually(t, func() bool {
		return len(leader.metadata.GetPartition(cursorsStream, 0).GetISR()) == 3
	}, 10*time.Second, 20*time.Millisecond)
	for i := int64(0); i < 20; i++ {
		require.NoError(t, client.SetCursor(context.Background(), "abc", "foo", 0, i))
	}
	var followers []*Server
	for _, s := range servers {
		if s != leader {
			followers = append(followers, s)
		}
	}
	stopped[leader] = true
	leader.Stop()
	newLeader := getPartitionLeader(t, 40*time.Second, cursorsStream, 0, followers...)
	p := newLeader.metadata.GetPartition(cursorsStream, 0)
	t.Logf("new leader %s isr=%v hw=%d newest=%d termCommitted=%v",
		newLeader.config.Clustering.ServerID, p.GetISR(), p.log.HighWatermark(), p.log.NewestOffset(), p.TermCommitted())
	nc, err := lift.Connect([]string{fmt.Sprintf("localhost:%d", ports[newLeader.config.Clustering.ServerID])})
	require.NoError(t, err)
	defer nc.Close()
	start := time.Now()
	off, err := nc.FetchCursor(context.Background(), "abc", "foo", 0)
	t.Logf("FetchCursor after graceful handoff: %d, %v in %v", off, err, time.Since(start))
	require.NoError(t, err)
	require.Equal(t, int64(19), off)
}
