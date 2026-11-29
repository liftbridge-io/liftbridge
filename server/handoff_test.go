package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	lift "github.com/liftbridge-io/go-liftbridge/v2"
	api "github.com/liftbridge-io/liftbridge-api/v2/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// handoffTestConfig returns a test server config with the shutdown handoff
// enabled and failover slow enough that only a handoff moves leadership
// within the test's time limits.
func handoffTestConfig(id string, bootstrap bool, port int) *Config {
	config := getTestConfig(id, bootstrap, port)
	config.Clustering.ShutdownHandoffTimeout = 5 * time.Second
	config.Clustering.ReplicaMaxLeaderTimeout = time.Minute
	config.Clustering.ReplicaMaxLagTime = time.Minute
	config.Clustering.ReplicaMaxIdleWait = 500 * time.Millisecond
	return config
}

// Ensure a partition leader stopping gracefully hands off its leadership to a
// caught-up ISR member and leaves the ISR, so the new leader commits right
// away instead of after ReplicaMaxLeaderTimeout and ReplicaMaxLagTime.
func TestShutdownHandsOffPartitionLeadership(t *testing.T) {
	defer cleanupStorage(t)

	s1 := runServerWithConfig(t, handoffTestConfig("a", true, 5050)) // Hosts NATS
	defer s1.Stop()
	s2 := runServerWithConfig(t, handoffTestConfig("b", false, 5051))
	defer s2.Stop()
	s3 := runServerWithConfig(t, handoffTestConfig("c", false, 5052))
	defer s3.Stop()
	servers := []*Server{s1, s2, s3}
	getMetadataLeader(t, 10*time.Second, servers...)

	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()

	// Find a stream whose partition leader isn't the NATS host.
	var (
		name   string
		leader *Server
	)
	for i := 0; i < 10; i++ {
		name = fmt.Sprintf("foo%d", i)
		require.NoError(t, client.CreateStream(context.Background(), name, name, lift.ReplicationFactor(3)))
		leader = getPartitionLeader(t, 10*time.Second, name, 0, servers...)
		if leader != s1 {
			break
		}
	}
	require.NotEqual(t, s1, leader, "no stream led by a server other than the NATS host")
	waitForISR(t, 10*time.Second, name, 0, 3, servers...)

	for i := 0; i < 10; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := client.Publish(ctx, name, []byte(fmt.Sprintf("m%d", i)), lift.AckPolicyAll())
		cancel()
		require.NoError(t, err)
	}

	start := time.Now()
	require.NoError(t, leader.Stop())
	require.Less(t, time.Since(start), 5*time.Second)

	var others []*Server
	for _, s := range servers {
		if s != leader {
			others = append(others, s)
		}
	}
	newLeader := getPartitionLeader(t, 3*time.Second, name, 0, others...)
	p := newLeader.metadata.GetPartition(name, 0)
	require.NotContains(t, p.GetISR(), leader.config.Clustering.ServerID,
		"stopped leader still in the ISR")

	// The new leader commits without waiting for the stopped server. (Call
	// the API on a running server directly: the Go client picks brokers by
	// hash, and the stopped one is still a known broker.)
	conn, err := grpc.Dial(fmt.Sprintf("localhost:%d", others[0].config.Port), grpc.WithInsecure())
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_, err = api.NewAPIClient(conn).Publish(ctx, &api.PublishRequest{
		Stream: name, Value: []byte("after"), AckInbox: "handoff-test-ack", AckPolicy: api.AckPolicy_ALL,
	})
	cancel()
	require.NoError(t, err)

	// Every acknowledged message is on the new leader.
	leaderConn, err := grpc.Dial(fmt.Sprintf("localhost:%d", newLeader.config.Port), grpc.WithInsecure())
	require.NoError(t, err)
	defer leaderConn.Close()
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sub, err := api.NewAPIClient(leaderConn).Subscribe(ctx, &api.SubscribeRequest{
		Stream: name, StartPosition: api.StartPosition_EARLIEST,
	})
	require.NoError(t, err)
	_, err = sub.Recv() // Empty message: subscription created.
	require.NoError(t, err)
	for i := 0; i < 10; i++ {
		msg, err := sub.Recv()
		require.NoError(t, err, "message %d missing after handoff", i)
		require.Equal(t, fmt.Sprintf("m%d", i), string(msg.Value))
	}
}

// Ensure a stop with nothing to hand off (single server, or a partition
// without another live ISR member) doesn't wait.
func TestShutdownHandoffNothingToHandOff(t *testing.T) {
	defer cleanupStorage(t)

	s1 := runServerWithConfig(t, handoffTestConfig("a", true, 5050))
	defer s1.Stop()
	getMetadataLeader(t, 10*time.Second, s1)

	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, client.CreateStream(context.Background(), "foo", "foo"))
	client.Close()

	start := time.Now()
	require.NoError(t, s1.Stop())
	require.Less(t, time.Since(start), 2*time.Second)
	// Stopping again is a no-op.
	require.NoError(t, s1.Stop())
}

// startHandoffCluster starts three servers (a hosts NATS) with the handoff
// enabled and returns them with a stream whose partition leader isn't a.
func startHandoffCluster(t *testing.T, publish int, configure func(*Config)) ([]*Server, *Server, string) {
	// Cleanups run last-registered first: stop the servers, then remove
	// their storage.
	t.Cleanup(func() { cleanupStorage(t) })
	var servers []*Server
	for i, id := range []string{"a", "b", "c"} {
		config := handoffTestConfig(id, i == 0, 5050+i)
		if configure != nil {
			configure(config)
		}
		s := runServerWithConfig(t, config)
		t.Cleanup(func() { s.Stop() })
		servers = append(servers, s)
	}
	getMetadataLeader(t, 10*time.Second, servers...)
	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("foo%d", i)
		require.NoError(t, client.CreateStream(context.Background(), name, name, lift.ReplicationFactor(3)))
		leader := getPartitionLeader(t, 10*time.Second, name, 0, servers...)
		if leader == servers[0] {
			continue
		}
		waitForISR(t, 10*time.Second, name, 0, 3, servers...)
		for j := 0; j < publish; j++ {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := client.Publish(ctx, name, []byte(fmt.Sprintf("m%d", j)), lift.AckPolicyAll())
			cancel()
			require.NoError(t, err)
		}
		return servers, leader, name
	}
	t.Fatal("no stream led by a server other than the NATS host")
	return nil, nil, ""
}

func publishAckAll(t *testing.T, s *Server, name string) error {
	conn, err := grpc.Dial(fmt.Sprintf("localhost:%d", s.config.Port), grpc.WithInsecure())
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err = api.NewAPIClient(conn).Publish(ctx, &api.PublishRequest{
		Stream: name, Value: []byte("x"), AckInbox: "handoff-test-ack", AckPolicy: api.AckPolicy_ALL,
	})
	return err
}

// Ensure a server that left the ISR on shutdown isn't added back before it
// stops (it fetched until its partitions closed), which would make leaders
// wait for it, and let it rejoin without the messages committed meanwhile.
func TestShutdownHandoffStoppedServerStaysOutOfISR(t *testing.T) {
	servers, leader, name := startHandoffCluster(t, 5, func(c *Config) {
		c.Clustering.ReplicaMaxLagTime = 2 * time.Second
		c.Clustering.ReplicaMaxIdleWait = 300 * time.Millisecond
	})
	require.NoError(t, leader.Stop())
	time.Sleep(5 * time.Second) // More than two lag times: any re-add has happened.

	stopped := leader.config.Clustering.ServerID
	for _, s := range servers {
		if s == leader {
			continue
		}
		for _, stream := range s.metadata.GetStreams() {
			for _, p := range stream.GetPartitions() {
				require.NotContains(t, p.GetISR(), stopped, "%s back in the ISR of %s on %s",
					stopped, p, s.config.Clustering.ServerID)
			}
		}
	}
	require.NoError(t, publishAckAll(t, servers[0], name))
}

// Ensure a partition with an empty log is handed off too (followers report
// offset -1).
func TestShutdownHandsOffEmptyPartition(t *testing.T) {
	servers, leader, name := startHandoffCluster(t, 0, nil)
	require.NoError(t, leader.Stop())
	var others []*Server
	for _, s := range servers {
		if s != leader {
			others = append(others, s)
		}
	}
	getPartitionLeader(t, 3*time.Second, name, 0, others...)
}

// Ensure a partition drained for a handoff that then fails takes publishes
// again.
func TestDrainForHandoffResume(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	config.Clustering.ReplicaMaxIdleWait = time.Hour
	server := runServerWithConfig(t, config)
	defer server.Stop()

	p := newFollowerPartitionWithLog(t, server)
	defer p.Close()
	require.NoError(t, p.SetLeader("a", 2))

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	require.True(t, p.drainForHandoff(ctx, 2))
	cancel()
	p.mu.RLock()
	require.Nil(t, p.sub)
	p.mu.RUnlock()

	p.resumePublishes(3) // Another epoch: no.
	p.mu.RLock()
	require.Nil(t, p.sub)
	p.mu.RUnlock()
	p.resumePublishes(2)
	p.mu.RLock()
	require.NotNil(t, p.sub)
	p.mu.RUnlock()
}

// Ensure a leader adds a replica back to the ISR only after it fetched since
// it left, reporting every committed message.
func TestReplicatorCanRejoin(t *testing.T) {
	defer cleanupStorage(t)

	config := getTestConfig("a", true, 5050)
	config.Clustering.ReplicaMaxIdleWait = time.Hour
	server := runServerWithConfig(t, config)
	defer server.Stop()

	p := newFollowerPartitionWithLog(t, server) // HW 4, log end 9
	defer p.Close()
	require.NoError(t, p.SetLeader("a", 2))
	p.mu.RLock()
	r := p.replicators["b"]
	p.mu.RUnlock()

	fetch := func(offset int64) {
		r.mu.Lock()
		r.fetched, r.lastOffset = true, offset
		r.mu.Unlock()
	}
	require.False(t, r.canRejoin(), "never fetched")
	fetch(3)
	require.False(t, r.canRejoin(), "behind the HW")
	fetch(4)
	require.True(t, r.canRejoin())

	require.NoError(t, p.RemoveFromISR("b"))
	require.False(t, r.canRejoin(), "no fetch since it left")
	fetch(9)
	require.True(t, r.canRejoin())
}
