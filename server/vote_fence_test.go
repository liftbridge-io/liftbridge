package server

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
)

// Ensure a server that lost its data doesn't vote while it catches up: with one
// other server down, the remaining one can't win with its vote (it may lack
// entries committed with the wiped server's earlier acks), and the cluster
// recovers once the other server is back (#563).
func TestWipedServerDoesNotVote(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c"}, func(cfg *Config) {
		cfg.Clustering.ReplicaMaxLeaderTimeout = 3 * time.Second
	})
	defer c.stopAll()
	client := c.client()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
	publishN(t, client, "foo", 0, 20)
	client.Close()

	// "b" stays up, "c" goes down, "a" loses its data.
	c.stop("c")
	c.stop("a")
	c.wipe("a")
	done := make(chan *Server, 1)
	go func() {
		cfg := getTestConfig("a", false, c.configs["a"].Port)
		cfg.Clustering.ShutdownHandoffTimeout = 0
		cfg.Clustering.ReplicaMaxLeaderTimeout = 3 * time.Second
		s, err := RunServerWithConfig(cfg)
		if err != nil {
			t.Logf("a: %v", err)
		}
		done <- s
	}()

	// b can't win: a doesn't vote.
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		require.NotEqual(t, raft.Leader, c.servers["b"].getRaft().State(),
			"b was elected with the vote of a server that lost its data")
		time.Sleep(100 * time.Millisecond)
	}

	// c comes back: a leader is elected, a rejoins and is reset.
	c.start("c")
	var a *Server
	select {
	case a = <-done:
	case <-time.After(90 * time.Second):
		t.Fatal("the wiped server never started")
	}
	require.NotNil(t, a)
	c.servers["a"] = a
	c.joined("a")
	client = c.client()
	defer client.Close()
	publishN(t, client, "foo", 20, 1)
	got := readAll(t, client, "foo")
	require.Len(t, got, 21, "committed messages lost: %v", got)
}

// Ensure a server joining for the first time may vote as soon as its admission
// is answered (it had no data to lose): otherwise a cluster growing while one
// of its servers fails could be left without a quorum.
func TestFreshJoinerVotes(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b"}, nil)
	defer c.stopAll()

	var fenced atomic.Int32
	fenced.Store(-1)
	testAfterJoin.set(func(s *Server, _ uint64) {
		if s.config.Clustering.ServerID == "c" {
			if s.voteFenced.Load() {
				fenced.Store(1)
			} else {
				fenced.Store(0)
			}
		}
	})
	defer testAfterJoin.set(nil)
	cfg := getTestConfig("c", false, 5052)
	c.ids = append(c.ids, "c")
	c.configs["c"] = cfg
	c.servers["c"] = runServerWithConfig(t, cfg)
	require.Eventually(t, func() bool { return fenced.Load() >= 0 }, 20*time.Second, 20*time.Millisecond)
	require.Equal(t, int32(0), fenced.Load(), "a fresh joiner is still fenced after its admission")
}
