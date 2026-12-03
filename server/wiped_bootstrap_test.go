package server

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

func peersTweak(ids []string) func(*Config) {
	return func(cfg *Config) {
		cfg.Clustering.RaftBootstrapSeed = false
		cfg.Clustering.RaftBootstrapPeers = ids
	}
}

// Ensure a peers-mode server that comes back with an empty data directory is
// reset like a joiner: it bootstraps (its configuration is the cluster's) and
// joins, and the committed messages are kept (#563).
func TestWipedPeerRejoins(t *testing.T) {
	defer cleanupStorage(t)
	ids := []string{"a", "b", "c"}
	c := startWipeCluster(t, ids, peersTweak(ids))
	defer c.stopAll()
	client := c.client()
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
	publishN(t, client, "foo", 0, 20)
	leader := getPartitionLeader(t, 10*time.Second, "foo", 0, c.running()...)
	lid := leader.config.Clustering.ServerID

	c.stop(lid)
	c.wipe(lid)
	c.start(lid)
	c.joined(lid)
	for _, s := range c.running() {
		leaderID, _ := s.metadata.GetPartition("foo", 0).GetLeader()
		require.NotEqual(t, lid, leaderID, "the wiped peer still leads")
	}
	publishN(t, client, "foo", 20, 1)
	got := readAll(t, client, "foo")
	require.Len(t, got, 21, "committed messages lost: %v", got)
}

// seedsOf returns the route addresses of the given test servers.
func seedsOf(ids ...string) []string {
	var out []string
	for _, id := range ids {
		out = append(out, fmt.Sprintf("127.0.0.1:%d", testRoutePort(id)))
	}
	return out
}

// startSeed starts a seed server that asks the others before bootstrapping
// (tests skip that by default, see skipSeedProbe), without waiting for it.
func startSeed(t *testing.T, cfg *Config) (*Server, chan error) {
	skipSeedProbe = false
	t.Cleanup(func() { skipSeedProbe = true })
	s := New(cfg)
	done := make(chan error, 1)
	go func() { done <- s.Start() }()
	return s, done
}

// Ensure a seed that comes back with an empty data directory joins the
// existing cluster (one of the other servers has state) instead of
// bootstrapping a second one, and is reset (#563).
func TestWipedSeedJoinsCluster(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c"}, nil)
	defer c.stopAll()
	client := c.client()
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
	publishN(t, client, "foo", 0, 20)

	c.stop("a")
	c.wipe("a")
	cfg := getTestConfig("a", true, c.configs["a"].Port)
	cfg.Clustering.ShutdownHandoffTimeout = 0
	cfg.Clustering.ReplicaMaxLeaderTimeout = time.Minute
	cfg.Clustering.Seeds = seedsOf("a", "b", "c")
	s, done := startSeed(t, cfg)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("the wiped seed never started")
	}
	c.servers["a"] = s
	require.False(t, s.raftBootstrap, "the wiped seed bootstrapped a new cluster")
	require.True(t, s.joiningWithoutData)
	c.joined("a")
	p := c.servers["b"].metadata.GetPartition("foo", 0)
	require.False(t, inISR(p, "a"), "the wiped seed wasn't reset: still in the ISR %v", p.GetISR())
	servers, err := s.metadata.getClusterServerIDs()
	require.NoError(t, err)
	require.Len(t, servers, 3, "the wiped seed isn't in the cluster's configuration")

	publishN(t, client, "foo", 20, 1)
	got := readAll(t, client, "foo")
	require.Len(t, got, 21, "committed messages lost: %v", got)
}

// Ensure a new seed that can connect to other servers waits for one to answer
// before bootstrapping, and bootstraps once one answers it has no state.
func TestSeedWaitsForAnotherServer(t *testing.T) {
	defer cleanupStorage(t)
	seedCfg := getTestConfig("a", true, 5050)
	seedCfg.Clustering.Seeds = seedsOf("a", "b")
	seed, done := startSeed(t, seedCfg)
	defer seed.Stop()
	select {
	case err := <-done:
		t.Fatalf("the seed started (err %v) before any other server answered", err)
	case <-time.After(3 * time.Second):
	}

	joiner := runServerWithConfig(t, getTestConfig("b", false, 5051))
	defer joiner.Stop()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("the seed never bootstrapped after a server answered")
	}
	require.True(t, seed.raftBootstrap)
	getMetadataLeader(t, 10*time.Second, seed, joiner)
}

// Ensure a wiped seed restarted with the whole cluster, while the other
// servers are still recovering their metadata, still learns that the cluster
// exists (they answer from their state on disk) and joins it.
func TestWipedSeedWholeClusterRestart(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c"}, nil)
	client := c.client()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
	publishN(t, client, "foo", 0, 20)
	client.Close()
	c.stopAll()
	for _, id := range c.ids {
		c.servers[id] = nil
	}
	c.wipe("a")

	// b and c are slow to start their Raft nodes.
	testBeforeSetRaft = func(s *Server) {
		if s.config.Clustering.ServerID != "a" {
			time.Sleep(5 * time.Second)
		}
	}
	defer func() { testBeforeSetRaft = nil }()
	type startedServer struct {
		id string
		s  *Server
	}
	started := make(chan startedServer, 2)
	for _, id := range []string{"b", "c"} {
		id := id
		cfg := getTestConfig(id, false, c.configs[id].Port)
		cfg.Clustering.ShutdownHandoffTimeout = 0
		cfg.Clustering.ReplicaMaxLeaderTimeout = time.Minute
		go func() {
			started <- startedServer{id, runServerWithConfig(t, cfg)}
		}()
	}
	time.Sleep(500 * time.Millisecond)
	cfg := getTestConfig("a", true, c.configs["a"].Port)
	cfg.Clustering.ShutdownHandoffTimeout = 0
	cfg.Clustering.ReplicaMaxLeaderTimeout = time.Minute
	cfg.Clustering.Seeds = seedsOf("a", "b", "c")
	s, done := startSeed(t, cfg)
	for i := 0; i < 2; i++ {
		r := <-started
		c.servers[r.id] = r.s
	}
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("the wiped seed never started")
	}
	c.servers["a"] = s
	defer c.stopAll()
	require.False(t, s.raftBootstrap, "the wiped seed bootstrapped a new cluster")
	c.joined("a")

	client = c.client()
	defer client.Close()
	publishN(t, client, "foo", 20, 1)
	got := readAll(t, client, "foo")
	require.Len(t, got, 21, "committed messages lost: %v", got)
}

// Ensure a seed whose earlier join didn't finish (joining marker, no Raft
// state) never bootstraps, even when the only other server around answers it
// has no state (as a new cluster's would): it waits to join.
func TestJoiningSeedNeverBootstraps(t *testing.T) {
	defer cleanupStorage(t)
	other := New(getTestConfig("b", false, 5051))
	go other.Start()
	defer other.Stop()
	cfg := getTestConfig("a", true, 5050)
	cfg.Clustering.Seeds = seedsOf("a", "b")
	require.NoError(t, os.MkdirAll(cfg.DataDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(cfg.DataDir, joiningMarker), nil, 0o644))
	s, done := startSeed(t, cfg)
	defer s.Stop()
	// It starts (the join runs in the background), but holds its partitions
	// and never bootstraps.
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the seed never started")
	}
	require.False(t, s.raftBootstrap, "a seed with a joining marker bootstrapped")
	time.Sleep(3 * time.Second)
	require.True(t, s.joinHolding(), "a seed with a joining marker stopped holding with no cluster to join")
	require.False(t, s.getRaft().State() == raft.Leader, "a seed with a joining marker leads")
}

// Ensure a new peers-mode cluster whose servers are still joining when a
// stream is created doesn't treat them as servers that lost their data: their
// first join only admits them (see ResetServerOp).
func TestFreshPeersStreamBeforeJoin(t *testing.T) {
	defer cleanupStorage(t)
	ids := []string{"a", "b", "c"}
	var servers []*Server
	for i, id := range ids {
		cfg := getTestConfig(id, false, 5050+i)
		cfg.Clustering.RaftBootstrapPeers = ids
		servers = append(servers, runServerWithConfig(t, cfg))
	}
	defer func() {
		for _, s := range servers {
			s.Stop()
		}
	}()
	getMetadataLeader(t, 10*time.Second, servers...)
	client, err := lift.Connect([]string{"localhost:5050", "localhost:5051", "localhost:5052"})
	require.NoError(t, err)
	defer client.Close()
	// Right away, while the servers may still be joining.
	require.Eventually(t, func() bool {
		return client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)) == nil
	}, 10*time.Second, 50*time.Millisecond)

	for i := 0; i < 5; i++ {
		var lastErr error
		require.Eventually(t, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, lastErr = client.Publish(ctx, "foo", []byte("m"), lift.AckPolicyAll())
			return lastErr == nil
		}, 30*time.Second, 100*time.Millisecond, "publish %d kept failing: %v", i, lastErr)
	}
	for _, s := range servers {
		p := s.metadata.GetPartition("foo", 0)
		require.False(t, p.LostData(), "a new partition was marked lost on %s", s.config.Clustering.ServerID)
	}
	waitForISR(t, 20*time.Second, "foo", 0, 3, servers...)
}

// Ensure a join whose answer is lost and that is retried (same nonce) doesn't
// reset a server that never lost anything: on a new peers cluster whose joins
// are answered only after streams exist, no partition is marked lost.
func TestLostJoinAnswerDoesNotReset(t *testing.T) {
	defer cleanupStorage(t)
	var (
		mu       sync.Mutex
		answered = map[string]bool{}
		release  = make(chan struct{})
	)
	testDropJoinAnswer.set(func(req *proto.RaftJoinRequest) bool {
		select {
		case <-release:
		default:
			return true // Handled, answer lost
		}
		mu.Lock()
		defer mu.Unlock()
		if !answered[req.NodeID] {
			answered[req.NodeID] = true
			return true // The first answer after the release is lost too
		}
		return false
	})
	defer func() { testDropJoinAnswer.set(nil) }()

	ids := []string{"a", "b", "c"}
	var servers []*Server
	for i, id := range ids {
		cfg := getTestConfig(id, false, 5050+i)
		cfg.Clustering.RaftBootstrapPeers = ids
		servers = append(servers, runServerWithConfig(t, cfg))
	}
	defer func() {
		for _, s := range servers {
			s.Stop()
		}
	}()
	ml := getMetadataLeader(t, 10*time.Second, servers...)
	// Every server was admitted (its first join applied), but none got an
	// answer.
	require.Eventually(t, func() bool {
		for _, id := range ids {
			if !ml.metadata.IsAdmitted(id) {
				return false
			}
		}
		return true
	}, 20*time.Second, 50*time.Millisecond)
	client, err := lift.Connect([]string{"localhost:5050", "localhost:5051", "localhost:5052"})
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	close(release)

	for _, s := range servers {
		s := s
		require.Eventually(t, func() bool { return !s.joinHolding() }, 30*time.Second, 50*time.Millisecond,
			"%s never finished joining", s.config.Clustering.ServerID)
	}
	for _, s := range servers {
		p := s.metadata.GetPartition("foo", 0)
		require.False(t, p.LostData(), "a new partition was marked lost on %s", s.config.Clustering.ServerID)
	}
	waitForISR(t, 20*time.Second, "foo", 0, 3, servers...)
}

// Ensure a wiped seed doesn't bootstrap a second cluster when the only other
// server answering is itself wiped (it has no state either) while the one with
// state is slow to start: it waits for every other seed to answer, then joins.
func TestWipedSeedWaitsForEverySeed(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c"}, nil)
	client := c.client()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
	publishN(t, client, "foo", 0, 20)
	client.Close()
	c.stopAll()
	for _, id := range c.ids {
		c.servers[id] = nil
	}
	c.wipe("a")
	c.wipe("b")

	// b (wiped, no bootstrap flags) starts and answers it has no state; c,
	// the only one with state, starts 4s later.
	bDone := make(chan *Server, 1)
	go func() {
		cfg := getTestConfig("b", false, c.configs["b"].Port)
		cfg.Clustering.ShutdownHandoffTimeout = 0
		cfg.Clustering.ReplicaMaxLeaderTimeout = time.Minute
		s, err := RunServerWithConfig(cfg)
		if err != nil {
			t.Logf("b: %v", err)
		}
		bDone <- s
	}()
	cfg := getTestConfig("a", true, c.configs["a"].Port)
	cfg.Clustering.ShutdownHandoffTimeout = 0
	cfg.Clustering.ReplicaMaxLeaderTimeout = time.Minute
	cfg.Clustering.Seeds = seedsOf("a", "b", "c")
	s, done := startSeed(t, cfg)
	time.Sleep(4 * time.Second)
	select {
	case err := <-done:
		t.Fatalf("the wiped seed started (err %v) before every other seed answered", err)
	default:
	}
	c.start("c")
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("the wiped seed never started")
	}
	c.servers["a"] = s
	defer c.stopAll()
	require.False(t, s.raftBootstrap, "the wiped seed bootstrapped a second cluster")
	// Two of the three servers lost their data (a majority): the one left may
	// lack committed entries, so the wiped servers don't vote for it (see
	// voteFenceTransport) and the cluster waits for an operator.
	time.Sleep(3 * time.Second)
	require.NotEqual(t, raft.Leader, c.servers["c"].getRaft().State(),
		"a server was elected with the votes of servers that lost their data")
	select {
	case b := <-bDone:
		if b != nil {
			b.Stop()
		}
	case <-time.After(90 * time.Second):
	}
}

// Ensure a wiped seed whose clustering.seeds lists no other server (the others
// dial it) still finds the cluster, which answers within the probe window, and
// joins it instead of bootstrapping.
func TestWipedLoneSeedJoins(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c"}, nil)
	defer c.stopAll()
	client := c.client()
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
	publishN(t, client, "foo", 0, 20)

	c.stop("a")
	c.wipe("a")
	cfg := getTestConfig("a", true, c.configs["a"].Port)
	cfg.Clustering.ShutdownHandoffTimeout = 0
	cfg.Clustering.ReplicaMaxLeaderTimeout = time.Minute
	cfg.Clustering.Seeds = seedsOf("a") // Only itself
	s, done := startSeed(t, cfg)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("the wiped seed never started")
	}
	c.servers["a"] = s
	require.False(t, s.raftBootstrap, "the wiped seed bootstrapped a new cluster")
	c.joined("a")
	publishN(t, client, "foo", 20, 1)
	got := readAll(t, client, "foo")
	require.Len(t, got, 21, "committed messages lost: %v", got)
}

// Ensure answers from servers that aren't in the seed's clustering.seeds don't
// count: a wiped seed whose seeds are all down waits for them, even while new
// servers answer they have no state.
func TestSeedProbeIgnoresOtherServers(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c"}, nil)
	client := c.client()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
	publishN(t, client, "foo", 0, 20)
	client.Close()
	c.stopAll()
	for _, id := range c.ids {
		c.servers[id] = nil
	}
	c.wipe("a")

	// d and e, new and not in a's seeds, answer they have no state.
	var others []*Server
	for i, id := range []string{"d", "e"} {
		s := New(getTestConfig(id, false, 5060+i))
		go s.Start()
		others = append(others, s)
	}
	defer func() {
		for _, s := range others {
			s.Stop()
		}
	}()
	cfg := getTestConfig("a", true, c.configs["a"].Port)
	cfg.Clustering.ShutdownHandoffTimeout = 0
	cfg.Clustering.ReplicaMaxLeaderTimeout = time.Minute
	cfg.Clustering.Seeds = seedsOf("a", "b", "c")
	s, done := startSeed(t, cfg)
	select {
	case err := <-done:
		t.Fatalf("the wiped seed started (err %v) on answers from servers outside its seeds", err)
	case <-time.After(4 * time.Second):
	}
	c.start("b")
	c.start("c")
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("the wiped seed never started")
	}
	c.servers["a"] = s
	defer c.stopAll()
	require.False(t, s.raftBootstrap, "the wiped seed bootstrapped a second cluster")
}

// Ensure a seed recognizes its own route address (to skip it) only when the
// port matches and the host is one of this machine's addresses, and matches
// probe answers to seeds by port and IP.
func TestSeedAddresses(t *testing.T) {
	cfg := getTestConfig("a", true, 5050)
	cfg.Clustering.Listen = HostPort{Host: "127.0.0.1", Port: 9393}
	s := New(cfg)
	require.True(t, s.isOwnRouteAddress("127.0.0.1:9393"))
	require.True(t, s.isOwnRouteAddress("localhost:9393"))
	require.False(t, s.isOwnRouteAddress("127.0.0.1:9394"), "another port is another server")
	require.False(t, s.isOwnRouteAddress("127.0.0.2:9393"), "another loopback address is another server")
	require.False(t, s.isOwnRouteAddress("unresolvable.invalid:9393"))

	require.True(t, seedIs("127.0.0.1:9394", "9394", []string{"127.0.0.1"}))
	require.True(t, seedIs("localhost:9394", "9394", []string{"10.0.0.5", "127.0.0.1"}))
	require.False(t, seedIs("127.0.0.1:9394", "9393", []string{"127.0.0.1"}))
	require.False(t, seedIs("127.0.0.2:9394", "9394", []string{"127.0.0.1"}))
}
