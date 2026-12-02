package server

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
	"github.com/stretchr/testify/require"
)

// blockingRaftLogListener blocks the Raft FSM inside Apply (listeners are
// called from it) once armed, until released.
type blockingRaftLogListener struct {
	mu      sync.Mutex
	armed   bool
	blocked chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingRaftLogListener() *blockingRaftLogListener {
	return &blockingRaftLogListener{
		blocked: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (l *blockingRaftLogListener) arm() {
	l.mu.Lock()
	l.armed = true
	l.mu.Unlock()
}

func (l *blockingRaftLogListener) Receive(*RaftLog) {
	l.mu.Lock()
	armed := l.armed
	l.armed = false
	l.mu.Unlock()
	if !armed {
		return
	}
	close(l.blocked)
	<-l.release
}

func (l *blockingRaftLogListener) unblock() {
	l.once.Do(func() { close(l.release) })
}

// Ensure Stop shuts Raft down, waiting for an in-flight FSM apply, before it
// closes streams. Otherwise applies run while (or after) partitions are closed.
func TestStopWaitsForRaftBeforeClosingStreams(t *testing.T) {
	defer cleanupStorage(t)

	server := runServerWithConfig(t, getTestConfig("a", true, 5050))
	stopped := false
	defer func() {
		if !stopped {
			server.Stop()
		}
	}()
	getMetadataLeader(t, 10*time.Second, server)
	// The seed admits itself right after it leads (see ResetServerOp): let
	// that entry apply before blocking the FSM on the next one.
	require.Eventually(t, func() bool { return server.metadata.IsAdmitted("a") },
		10*time.Second, 10*time.Millisecond)

	listener := newBlockingRaftLogListener()
	defer listener.unblock()
	server.AddRaftLogListener(listener)

	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()

	// Create a stream; the FSM blocks after applying it.
	listener.arm()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		client.CreateStream(ctx, "foo")
	}()
	select {
	case <-listener.blocked:
	case <-time.After(10 * time.Second):
		t.Fatal("FSM did not apply the stream creation")
	}
	partition := server.metadata.GetPartition("foo", 0)
	require.NotNil(t, partition)

	done := make(chan error, 1)
	go func() { done <- server.Stop() }()
	select {
	case <-done:
		t.Fatal("Stop returned while an FSM apply was in flight")
	case <-time.After(300 * time.Millisecond):
	}
	// Streams aren't closed yet: Raft shutdown (waiting for the apply) comes
	// first.
	require.NotNil(t, server.metadata.GetStream("foo"), "streams closed before Raft stopped")

	listener.unblock()
	select {
	case err := <-done:
		require.NoError(t, err)
		stopped = true
	case <-time.After(10 * time.Second):
		t.Fatal("Stop did not return after the FSM apply finished")
	}
	partition.mu.RLock()
	closed := partition.isClosed
	partition.mu.RUnlock()
	require.True(t, closed, "partition left open after Stop")
}

// Ensure Stop works on a server that never started (no Raft node).
func TestStopWithoutStart(t *testing.T) {
	server := New(getTestConfig("a", true, 5050))
	require.NoError(t, server.Stop())
	require.NoError(t, server.Stop())
}

// Ensure servers with the activity stream enabled start and stop repeatedly
// without panicking: the activity dispatcher reads the Raft store, which Stop
// closes, and leadership actions can race shutdown.
func TestStartStopWithActivityStream(t *testing.T) {
	defer cleanupStorage(t)

	for i := 0; i < 5; i++ {
		config := getTestConfig("a", true, 5050)
		config.ActivityStream.Enabled = true
		server := runServerWithConfig(t, config)
		getMetadataLeader(t, 10*time.Second, server)
		if i%2 == 0 {
			// Sometimes stop right away, while leadership actions may still
			// be running.
			client, err := lift.Connect([]string{"localhost:5050"})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			// The data dir persists across iterations, so it may exist.
			if err := client.CreateStream(ctx, "foo"); err != lift.ErrStreamExists {
				require.NoError(t, err)
			}
			cancel()
			client.Close()
		}
		require.NoError(t, server.Stop())
	}
}

// Ensure Stop returns promptly on a node whose cluster has lost quorum: Raft
// shutdown must not wait on unreachable peers indefinitely.
func TestStopAfterLosingQuorum(t *testing.T) {
	defer cleanupStorage(t)

	s1 := runServerWithConfig(t, getTestConfig("a", true, 5050))
	s1Stopped := false
	defer func() {
		if !s1Stopped {
			s1.Stop()
		}
	}()
	s2 := runServerWithConfig(t, getTestConfig("b", false, 5051))
	defer s2.Stop()
	getMetadataLeader(t, 10*time.Second, s1, s2)

	// Stop the joined node; the seed (which hosts embedded NATS) is left
	// without quorum.
	require.NoError(t, s2.Stop())

	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- s1.Stop() }()
	select {
	case <-done:
		s1Stopped = true
	case <-time.After(30 * time.Second):
		t.Fatal("Stop hung on a node without quorum")
	}
	t.Logf("Stop without quorum took %s", time.Since(start))
}

// Ensure Stop right after a restart, while the Raft log may still be
// replaying, neither hangs nor panics.
func TestStopDuringRecovery(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	server := runServerWithConfig(t, config)
	getMetadataLeader(t, 10*time.Second, server)
	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	for i := 0; i < 30; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		require.NoError(t, client.CreateStream(ctx, fmt.Sprintf("s%d", i)))
		cancel()
	}
	client.Close()
	require.NoError(t, server.Stop())

	server = runServerWithConfig(t, config)
	done := make(chan error, 1)
	go func() { done <- server.Stop() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("Stop hung during recovery")
	}
}

// Ensure a server stopped while starting, after its Raft node started but
// before it's published, fails to start cleanly: no double close of
// raftInitialized, and the node is shut down.
func TestStopBeforeRaftPublished(t *testing.T) {
	defer cleanupStorage(t)
	testBeforeSetRaft = func(s *Server) { require.NoError(t, s.Stop()) }
	defer func() { testBeforeSetRaft = nil }()

	server := New(getTestConfig("a", true, 5050))
	require.Error(t, server.Start())
	require.NoError(t, server.Stop())

	// The ports and data are free: a new server starts.
	testBeforeSetRaft = nil
	server = runServerWithConfig(t, getTestConfig("a", true, 5050))
	defer server.Stop()
	getMetadataLeader(t, 10*time.Second, server)
}
