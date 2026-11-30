package server

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	lift "github.com/liftbridge-io/go-liftbridge/v2"
	"github.com/stretchr/testify/require"
)

// startManyPartitionsCluster starts the handoff cluster with extra
// single-partition streams (leaders are placed by load, so they spread) and
// returns the servers, the server to stop (b: a hosts NATS) and the streams it
// leads.
func startManyPartitionsCluster(t *testing.T, timeout time.Duration) ([]*Server, *Server, []string) {
	servers, _, _ := startHandoffCluster(t, 0, func(c *Config) {
		c.Clustering.ShutdownHandoffTimeout = timeout
	})
	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()
	for i := 0; i < 18; i++ {
		name := fmt.Sprintf("many%d", i)
		require.NoError(t, client.CreateStream(context.Background(), name, name, lift.ReplicationFactor(3)))
		waitForISR(t, 10*time.Second, name, 0, 3, servers...)
	}
	victim := servers[1]
	var led []string
	for _, stream := range victim.metadata.GetStreams() {
		if leader, _ := stream.GetPartition(0).GetLeader(); leader == victim.config.Clustering.ServerID {
			led = append(led, stream.GetName())
		}
	}
	require.GreaterOrEqual(t, len(led), 3, "b leads too few partitions")
	return servers, victim, led
}

// Ensure a server stopping hands off the partitions it leads several at a
// time, and leaves each new leader's ISR.
func TestShutdownHandsOffPartitionsConcurrently(t *testing.T) {
	var inFlight, peak int32
	handoffHook = func() {
		n := atomic.AddInt32(&inFlight, 1)
		for {
			p := atomic.LoadInt32(&peak)
			if n <= p || atomic.CompareAndSwapInt32(&peak, p, n) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
		atomic.AddInt32(&inFlight, -1)
	}
	defer func() { handoffHook = nil }()

	servers, victim, led := startManyPartitionsCluster(t, 30*time.Second)
	stopped := victim.config.Clustering.ServerID
	require.NoError(t, victim.Stop())
	require.Greater(t, atomic.LoadInt32(&peak), int32(1), "handoffs didn't overlap")

	for _, name := range led {
		p := servers[0].metadata.GetPartition(name, 0)
		leader, _ := p.GetLeader()
		require.NotEqual(t, stopped, leader, "partition %s not handed off", name)
		require.NotContains(t, p.GetISR(), stopped, "partition %s kept the stopped server in its ISR", name)
	}
}

// Ensure a handoff cut short by its timeout leaves no partition handed off
// with the stopped server still in its ISR (the new leader would wait for it
// to commit).
func TestShutdownHandoffTimeoutKeepsISRConsistent(t *testing.T) {
	// Leaves time to start only the first batch (see handoffStartReserve).
	servers, victim, led := startManyPartitionsCluster(t, handoffStartReserve+100*time.Millisecond)
	stopped := victim.config.Clustering.ServerID
	require.NoError(t, victim.Stop())
	time.Sleep(500 * time.Millisecond) // Let the last changes apply everywhere

	handedOff := 0
	for _, name := range led {
		p := servers[0].metadata.GetPartition(name, 0)
		if leader, _ := p.GetLeader(); leader == stopped {
			continue // Not handed off: followers fail it over
		}
		handedOff++
		require.NotContains(t, p.GetISR(), stopped, "partition %s kept the stopped server in its ISR", name)
	}
	t.Logf("handed off %d of %d", handedOff, len(led))
	if len(led) > handoffConcurrency {
		require.Less(t, handedOff, len(led), "the timeout didn't cut the handoff short")
	}
}
