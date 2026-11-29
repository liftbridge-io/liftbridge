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
