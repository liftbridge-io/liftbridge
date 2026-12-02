package server

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/hashicorp/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// wipeCluster runs servers on fixed ports for the tests of servers that lose
// their data (#563).
type wipeCluster struct {
	t       *testing.T
	ids     []string
	configs map[string]*Config
	servers map[string]*Server
	tweak   func(*Config)
}

func startWipeCluster(t *testing.T, ids []string, tweak func(*Config)) *wipeCluster {
	c := &wipeCluster{t: t, ids: ids, configs: map[string]*Config{}, servers: map[string]*Server{}, tweak: tweak}
	for i, id := range ids {
		cfg := getTestConfig(id, i == 0, 5050+i)
		cfg.Clustering.ShutdownHandoffTimeout = 0
		cfg.Clustering.ReplicaMaxLeaderTimeout = time.Minute
		if tweak != nil {
			tweak(cfg)
		}
		c.configs[id] = cfg
		c.servers[id] = runServerWithConfig(t, cfg)
	}
	ml := getMetadataLeader(t, 10*time.Second, c.running()...)
	require.Eventually(t, func() bool {
		members, err := ml.metadata.getClusterServerIDs()
		return err == nil && len(members) == len(ids)
	}, 10*time.Second, 50*time.Millisecond)
	// Servers that join start their partitions once admitted, and every
	// server is admitted (see AdmitServerOp).
	for _, id := range ids {
		c.joined(id)
	}
	require.Eventually(t, func() bool {
		for _, id := range ids {
			if !ml.metadata.IsAdmitted(id) {
				return false
			}
		}
		return true
	}, 20*time.Second, 50*time.Millisecond, "not every server was admitted")
	return c
}

func (c *wipeCluster) running() []*Server {
	var out []*Server
	for _, id := range c.ids {
		if s := c.servers[id]; s != nil {
			out = append(out, s)
		}
	}
	return out
}

func (c *wipeCluster) stopAll() {
	for _, s := range c.running() {
		s.Stop()
	}
}

func (c *wipeCluster) stop(id string) {
	c.servers[id].Stop()
	c.servers[id] = nil
}

// start starts a stopped server again, as a joining (not bootstrapping) one.
func (c *wipeCluster) start(id string) {
	port := c.configs[id].Port
	cfg := getTestConfig(id, false, port)
	cfg.Clustering.ShutdownHandoffTimeout = 0
	cfg.Clustering.ReplicaMaxLeaderTimeout = time.Minute
	if c.tweak != nil {
		c.tweak(cfg)
	}
	c.servers[id] = runServerWithConfig(c.t, cfg)
}

// wipe deletes a stopped server's data directory.
func (c *wipeCluster) wipe(id string) {
	require.NoError(c.t, os.RemoveAll(c.configs[id].DataDir))
}

func (c *wipeCluster) client() lift.Client {
	var addrs []string
	for _, s := range c.running() {
		addrs = append(addrs, fmt.Sprintf("localhost:%d", s.config.Port))
	}
	client, err := lift.Connect(addrs)
	require.NoError(c.t, err)
	return client
}

// joined waits until a server that joined without state has started its
// partitions (see recoveryState.joinHold).
func (c *wipeCluster) joined(id string) {
	s := c.servers[id]
	require.Eventually(c.t, func() bool {
		s.fsmMu.Lock()
		defer s.fsmMu.Unlock()
		return !s.recovery.joinHold && !s.recovery.active
	}, 20*time.Second, 20*time.Millisecond, "server %s never finished joining", id)
}

func publishN(t *testing.T, client lift.Client, stream string, from, n int) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := from; i < from+n; i++ {
		_, err := client.Publish(ctx, stream, []byte(fmt.Sprint(i)), lift.AckPolicyAll())
		require.NoError(t, err)
	}
}

func readAll(t *testing.T, client lift.Client, stream string) []string {
	var (
		mu  sync.Mutex
		got []string
	)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = client.Subscribe(ctx, stream, func(msg *lift.Message, err error) {
		if err == nil {
			mu.Lock()
			got = append(got, string(msg.Value()))
			mu.Unlock()
		}
	}, lift.StartAtEarliestReceived())
	<-ctx.Done()
	mu.Lock()
	defer mu.Unlock()
	return append([]string(nil), got...)
}

// startUnjoined starts a wiped server whose joins aren't answered, so it
// fails to start after Raft has persisted state (as a crash during its join
// would leave it).
func (c *wipeCluster) startUnjoined(id string) {
	testDropJoin.set(func(*Server) bool { return true })
	old := raftJoinAttempts
	raftJoinAttempts = 3
	defer func() {
		testDropJoin.set(nil)
		raftJoinAttempts = old
	}()
	cfg := getTestConfig(id, false, c.configs[id].Port)
	cfg.Clustering.ShutdownHandoffTimeout = 0
	cfg.Clustering.ReplicaMaxLeaderTimeout = time.Minute
	if c.tweak != nil {
		c.tweak(cfg)
	}
	_, err := RunServerWithConfig(cfg)
	require.Error(c.t, err)
	_, err = os.Stat(filepath.Join(cfg.DataDir, joiningMarker))
	require.NoError(c.t, err, "no joining marker after a failed join")
}

func inISR(p *partition, id string) bool {
	for _, m := range p.GetISR() {
		if m == id {
			return true
		}
	}
	return false
}

// Ensure a partition leader that comes back with an empty data directory (same
// server ID) doesn't lead with an empty log and lose committed messages: the
// leadership moves to another ISR member before it rejoins, and it catches up
// as a follower (#563). Also with a metadata log longer than one replication
// batch, and with the log compacted (the server gets a snapshot).
func TestWipedLeaderRejoinKeepsMessages(t *testing.T) {
	for _, variant := range []string{"plain", "long log", "snapshot"} {
		t.Run(variant, func(t *testing.T) {
			defer cleanupStorage(t)
			if variant == "snapshot" {
				testRaftTrailingLogs = 1
				defer func() { testRaftTrailingLogs = 0 }()
			}
			// The wiped server must never lead foo while it rejoins, not
			// even while replaying the entries from when it led it.
			var wipedID atomic.Value
			wipedID.Store("")
			var ledFoo atomic.Bool
			testOnBecomeLeader.set(func(p *partition) {
				if p.Stream == "foo" && p.srv.config.Clustering.ServerID == wipedID.Load().(string) {
					ledFoo.Store(true)
				}
			})
			defer func() { testOnBecomeLeader.set(nil) }()

			c := startWipeCluster(t, []string{"a", "b", "c"}, nil)
			defer c.stopAll()
			client := c.client()
			defer client.Close()

			if variant == "long log" {
				for i := 0; i < 70; i++ {
					require.NoError(t, client.CreateStream(context.Background(), fmt.Sprintf("s%d", i)))
				}
			}
			require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
			waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
			publishN(t, client, "foo", 0, 20)
			leader := getPartitionLeader(t, 10*time.Second, "foo", 0, c.running()...)
			lid := leader.config.Clustering.ServerID

			c.stop(lid)
			c.wipe(lid)
			wipedID.Store(lid)
			if variant == "snapshot" {
				require.NoError(t, client.CreateStream(context.Background(), "later"))
				for _, s := range c.running() {
					require.NoError(t, s.getRaft().Snapshot().Error())
				}
			}
			c.start(lid)
			c.joined(lid)
			if variant == "snapshot" {
				waitForSnapshotInstalled(t, c.servers[lid])
			}

			for _, s := range c.running() {
				p := s.metadata.GetPartition("foo", 0)
				leaderID, _ := p.GetLeader()
				require.NotEqual(t, lid, leaderID, "the wiped server still leads")
			}
			require.False(t, ledFoo.Load(), "the wiped server led foo while rejoining")
			publishN(t, client, "foo", 20, 1)
			got := readAll(t, client, "foo")
			require.Len(t, got, 21, "committed messages lost: %v", got)
			require.Equal(t, "0", got[0])

			// It catches up and rejoins the ISR.
			require.Eventually(t, func() bool {
				p := c.servers[lid].metadata.GetPartition("foo", 0)
				return inISR(p, lid) && p.log.NewestOffset() == 20
			}, 30*time.Second, 100*time.Millisecond, "the wiped server never caught up")
		})
	}
}

// Ensure a follower that comes back with an empty data directory leaves the
// ISR before it rejoins, so a failover right after can't elect it (#563).
func TestWipedFollowerLeavesISR(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c"}, func(cfg *Config) {
		cfg.Clustering.ReplicaMaxLeaderTimeout = 3 * time.Second // Fail the leader over quickly
	})
	defer c.stopAll()
	client := c.client()
	defer client.Close()

	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
	publishN(t, client, "foo", 0, 20)
	leader := getPartitionLeader(t, 10*time.Second, "foo", 0, c.running()...)
	lid := leader.config.Clustering.ServerID
	var fid string
	for _, id := range c.ids {
		if id != lid {
			fid = id
			break
		}
	}

	c.stop(fid)
	c.wipe(fid)
	c.start(fid)
	c.joined(fid)
	p := leader.metadata.GetPartition("foo", 0)
	require.False(t, inISR(p, fid), "the wiped follower is still in the ISR: %v", p.GetISR())

	// The leader fails right away: the other follower takes over.
	c.stop(lid)
	newLeader := getPartitionLeader(t, 40*time.Second, "foo", 0, c.running()...)
	require.NotEqual(t, fid, newLeader.config.Clustering.ServerID)
	nc := c.client()
	defer nc.Close()
	got := readAll(t, nc, "foo")
	require.Len(t, got, 20, "committed messages lost: %v", got)
}

// Ensure a partition whose only in-sync replica comes back with an empty data
// directory stays offline (it must not lead empty, which would truncate the
// replicas that still have older messages), across restarts (#563).
func TestWipedSoleISRStaysOffline(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c", "d", "e"}, func(cfg *Config) {
		cfg.Clustering.ReplicaMaxLagTime = 2 * time.Second
	})
	defer c.stopAll()
	client := c.client()
	defer client.Close()

	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(2)))
	waitForISR(t, 10*time.Second, "foo", 0, 2, c.running()...)
	publishN(t, client, "foo", 0, 5)
	leader := getPartitionLeader(t, 10*time.Second, "foo", 0, c.running()...)
	lid := leader.config.Clustering.ServerID
	p := leader.metadata.GetPartition("foo", 0)
	var fid string
	for _, id := range p.GetReplicas() {
		if id != lid {
			fid = id
		}
	}

	// The follower stops; the ISR shrinks to the leader, which commits more.
	c.stop(fid)
	waitForISR(t, 20*time.Second, "foo", 0, 1, c.running()...)
	publishN(t, client, "foo", 5, 3)

	// The leader loses its data while the follower is down.
	c.stop(lid)
	c.wipe(lid)
	c.start(lid)
	c.joined(lid)
	c.start(fid)
	partitionOn := func(id string) *partition {
		var p *partition
		require.Eventually(t, func() bool {
			p = c.servers[id].metadata.GetPartition("foo", 0)
			return p != nil && p.log != nil
		}, 10*time.Second, 20*time.Millisecond)
		return p
	}

	// It never leads, and the out-of-sync replica keeps its messages.
	offline := func() {
		_, startEpoch := partitionOn(lid).GetLeader()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			wp := partitionOn(lid)
			_, epoch := wp.GetLeader()
			require.Equal(t, startEpoch, epoch, "the lost partition's leader epoch keeps changing")
			require.True(t, wp.LostData(), "partition not marked lost")
			require.False(t, wp.IsLeader(), "the wiped sole ISR member leads")
			leader, _ := wp.GetLeader()
			require.Equal(t, lid, leader, "the partition moved to a new leader")
			require.Equal(t, int64(4), partitionOn(fid).log.NewestOffset(),
				"the out-of-sync replica's messages were truncated")
			time.Sleep(100 * time.Millisecond)
		}
	}
	offline()
	wp := partitionOn(lid)
	_, err := os.Stat(filepath.Join(wp.dir, lostDataMarker))
	require.NoError(t, err)

	// Still offline after a restart.
	c.stop(lid)
	c.start(lid)
	offline()
}

// Ensure a new server joining the cluster changes nothing: no partition is
// reset.
func TestFreshServerJoinResetsNothing(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c"}, nil)
	defer c.stopAll()
	client := c.client()
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
	leader := getPartitionLeader(t, 10*time.Second, "foo", 0, c.running()...)
	epoch := leader.metadata.GetPartition("foo", 0).GetEpoch()

	cfg := getTestConfig("d", false, 5053)
	c.ids = append(c.ids, "d")
	c.configs["d"] = cfg
	c.servers["d"] = runServerWithConfig(t, cfg)
	c.joined("d")
	require.Equal(t, epoch, leader.metadata.GetPartition("foo", 0).GetEpoch(), "a fresh join reset a partition")
	require.Len(t, leader.metadata.GetPartition("foo", 0).GetISR(), 3)
}

// Ensure a wiped server that restarts before its join finished (Raft had
// persisted state) joins again and is reset, rather than starting as a member
// in good standing, and a failover then keeps the committed messages.
func TestWipedRestartDuringJoin(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c"}, func(cfg *Config) {
		cfg.Clustering.ReplicaMaxLeaderTimeout = 3 * time.Second
	})
	defer c.stopAll()
	client := c.client()
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
	publishN(t, client, "foo", 0, 20)
	leader := getPartitionLeader(t, 10*time.Second, "foo", 0, c.running()...)
	lid := leader.config.Clustering.ServerID
	var fid string
	for _, id := range c.ids {
		if id != lid {
			fid = id
			break
		}
	}

	c.stop(fid)
	c.wipe(fid)
	c.startUnjoined(fid)
	c.start(fid)
	c.joined(fid)
	p := leader.metadata.GetPartition("foo", 0)
	require.False(t, inISR(p, fid), "the wiped follower is still in the ISR: %v", p.GetISR())
	_, err := os.Stat(filepath.Join(c.configs[fid].DataDir, joiningMarker))
	require.True(t, os.IsNotExist(err), "joining marker left after the join")

	// The leader fails right away: the other follower takes over.
	c.stop(lid)
	newLeader := getPartitionLeader(t, 40*time.Second, "foo", 0, c.running()...)
	require.NotEqual(t, fid, newLeader.config.Clustering.ServerID)
	nc := c.client()
	defer nc.Close()
	got := readAll(t, nc, "foo")
	require.Len(t, got, 20, "committed messages lost: %v", got)
}

// Ensure a wiped server can't become the metadata leader while it holds (it
// doesn't vote, even for itself), so it never answers its own join with its
// earlier state, and is reset once its join is answered.
func TestWipedSelfAnsweredJoin(t *testing.T) {
	defer cleanupStorage(t)
	var wipedID atomic.Value
	wipedID.Store("")
	var ledFoo atomic.Bool
	testOnBecomeLeader.set(func(p *partition) {
		if p.Stream == "foo" && p.srv.config.Clustering.ServerID == wipedID.Load().(string) {
			ledFoo.Store(true)
		}
	})
	defer func() { testOnBecomeLeader.set(nil) }()

	c := startWipeCluster(t, []string{"a", "b", "c"}, nil)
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
	wipedID.Store(lid)
	// Only the wiped server answers joins: it must become metadata leader
	// to join.
	testDropJoin.set(func(s *Server) bool { return s.config.Clustering.ServerID != lid })
	defer func() { testDropJoin.set(nil) }()

	cfg := getTestConfig(lid, false, c.configs[lid].Port)
	cfg.Clustering.ShutdownHandoffTimeout = 0
	cfg.Clustering.ReplicaMaxLeaderTimeout = time.Minute
	done := make(chan *Server, 1)
	go func() {
		s, err := RunServerWithConfig(cfg)
		if err != nil {
			t.Logf("start error: %v", err)
		}
		done <- s
	}()
	// While it holds, it doesn't vote, not even for itself (see
	// voteFenceTransport): metadata leadership can't move to it.
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		ml := getMetadataLeader(t, 10*time.Second, c.running()...)
		require.NotEqual(t, lid, ml.config.Clustering.ServerID)
		_ = ml.getRaft().LeadershipTransferToServer(raft.ServerID(lid), raft.ServerAddress(lid)).Error()
		time.Sleep(500 * time.Millisecond)
	}
	// Once its joins are answered, it rejoins like any other.
	testDropJoin.set(nil)
	var w *Server
	select {
	case w = <-done:
	case <-time.After(40 * time.Second):
		t.Fatal("wiped server never started")
	}
	require.NotNil(t, w)
	c.servers[lid] = w
	c.joined(lid)
	require.False(t, ledFoo.Load(), "the wiped server led foo while rejoining")
	publishN(t, client, "foo", 20, 1)
	got := readAll(t, client, "foo")
	require.Len(t, got, 21, "committed messages lost: %v", got)
}

// Ensure an ISR addition of a server the leader requested from an earlier
// incarnation's fetches (not applied yet) doesn't re-admit it after it lost
// its data: the reset forgets it.
func TestWipedStalePendingExpand(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c"}, func(cfg *Config) {
		cfg.Clustering.ReplicaMaxLagTime = 2 * time.Second
		cfg.Clustering.ReplicaMaxLeaderTimeout = 2 * time.Second
	})
	defer c.stopAll()
	client := c.client()
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(3)))
	waitForISR(t, 10*time.Second, "foo", 0, 3, c.running()...)
	leader := getPartitionLeader(t, 10*time.Second, "foo", 0, c.running()...)
	lid := leader.config.Clustering.ServerID
	var fid string
	for _, id := range c.ids {
		if id != lid {
			fid = id
			break
		}
	}
	lp := leader.metadata.GetPartition("foo", 0)

	// The follower drops out of the ISR; messages are committed without it.
	c.stop(fid)
	require.Eventually(t, func() bool { return !inISR(lp, fid) }, 20*time.Second, 50*time.Millisecond)
	publishN(t, client, "foo", 0, 20)

	// Its addition can't be applied for now (metadata leader unavailable).
	var blocked atomic.Bool
	blocked.Store(true)
	lp.mu.RLock()
	r := lp.replicators[fid]
	lp.mu.RUnlock()
	r.mu.Lock()
	r.expand = func(req *proto.ExpandISROp) *status.Status {
		if blocked.Load() {
			return status.New(codes.Unavailable, "test: metadata leader unavailable")
		}
		return leader.metadata.ExpandISR(context.Background(), req)
	}
	r.mu.Unlock()

	// It restarts with its data and catches up: the leader marks it pending.
	c.start(fid)
	require.Eventually(t, func() bool { return isPending(lp, fid) }, 20*time.Second, 50*time.Millisecond)

	// It then loses its data and rejoins. While it's held, the addition
	// becomes possible again.
	c.stop(fid)
	c.wipe(fid)
	var addedWhileHeld atomic.Bool
	testAfterJoin.set(func(s *Server, _ uint64) {
		if s.config.Clustering.ServerID != fid {
			return
		}
		blocked.Store(false)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if inISR(lp, fid) {
				addedWhileHeld.Store(true)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	})
	defer func() { testAfterJoin.set(nil) }()
	c.start(fid)
	testAfterJoin.set(nil)
	require.False(t, addedWhileHeld.Load(), "a stale ISR addition re-admitted the wiped server before it fetched")
}

// Ensure a partition whose only in-sync replica lost its data stays offline
// when that server restarts before its join finished.
func TestWipedSoleISRRestartDuringJoin(t *testing.T) {
	defer cleanupStorage(t)
	c := startWipeCluster(t, []string{"a", "b", "c", "d", "e"}, func(cfg *Config) {
		cfg.Clustering.ReplicaMaxLagTime = 2 * time.Second
	})
	defer c.stopAll()
	client := c.client()
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo", lift.ReplicationFactor(2)))
	waitForISR(t, 10*time.Second, "foo", 0, 2, c.running()...)
	publishN(t, client, "foo", 0, 5)
	leader := getPartitionLeader(t, 10*time.Second, "foo", 0, c.running()...)
	lid := leader.config.Clustering.ServerID
	var fid string
	for _, id := range leader.metadata.GetPartition("foo", 0).GetReplicas() {
		if id != lid {
			fid = id
		}
	}
	c.stop(fid)
	waitForISR(t, 20*time.Second, "foo", 0, 1, c.running()...)
	publishN(t, client, "foo", 5, 3)

	c.stop(lid)
	c.wipe(lid)
	c.startUnjoined(lid)
	c.start(lid)
	c.joined(lid)
	c.start(fid)
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		wp := c.servers[lid].metadata.GetPartition("foo", 0)
		require.True(t, wp.LostData(), "partition not marked lost")
		require.False(t, wp.IsLeader(), "the wiped sole ISR member leads")
		if fp := c.servers[fid].metadata.GetPartition("foo", 0); fp != nil && fp.log != nil {
			require.Equal(t, int64(4), fp.log.NewestOffset(), "the out-of-sync replica's messages were truncated")
		}
		time.Sleep(100 * time.Millisecond)
	}
}
