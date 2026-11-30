package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	lift "github.com/liftbridge-io/go-liftbridge/v2"
	"github.com/stretchr/testify/require"
)

// Ensure the leader wakes an idle follower only when its HW advanced past what
// the follower last learned, once per advance.
func TestReplicatorHWAdvanced(t *testing.T) {
	_, p := newCommitSafetyServer(t)
	r := newReplicator(5, "b", p)

	require.False(t, r.hwAdvanced(3), "not idle")
	r.mu.Lock()
	r.waiter = make(chan struct{})
	r.mu.Unlock()
	r.setSentHW(2)
	require.True(t, r.hwAdvanced(3))
	require.False(t, r.hwAdvanced(3), "woken twice for one advance")
	require.False(t, r.hwAdvanced(2))
	require.True(t, r.hwAdvanced(4))
}

// Ensure a caught-up follower learns the leader's HW as it advances rather
// than after its idle wait (its ISR-replica readers otherwise lag behind).
func TestFollowerLearnsHWAdvances(t *testing.T) {
	defer cleanupStorage(t)
	configure := func(c *Config) {
		c.Clustering.ReplicaMaxIdleWait = 30 * time.Second
		c.Clustering.ReplicaMaxLagTime = time.Minute // Stays in the ISR while idle
	}
	s1Config := getTestConfig("a", true, 5050)
	configure(s1Config)
	s1 := runServerWithConfig(t, s1Config)
	defer s1.Stop()
	s2Config := getTestConfig("b", false, 5051)
	configure(s2Config)
	s2 := runServerWithConfig(t, s2Config)
	defer s2.Stop()
	getMetadataLeader(t, 10*time.Second, s1, s2)

	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.CreateStream(context.Background(), "foo", "foo", lift.ReplicationFactor(2)))
	leader := getPartitionLeader(t, 10*time.Second, "foo", 0, s1, s2)
	follower := s1
	if leader == s1 {
		follower = s2
	}
	waitForISR(t, 10*time.Second, "foo", 0, 2, s1, s2)

	// The leader answers a caught-up fetch before advancing the HW for the
	// offset it reported about half the time: repeat.
	for round := 0; round < 10; round++ {
		_, err := client.Publish(context.Background(), "foo", []byte(fmt.Sprintf("m%d", round)),
			lift.AckPolicyAll())
		require.NoError(t, err)
		want := leader.metadata.GetPartition("foo", 0).log.HighWatermark()
		deadline := time.Now().Add(2 * time.Second)
		for follower.metadata.GetPartition("foo", 0).log.HighWatermark() < want {
			require.True(t, time.Now().Before(deadline), "round %d: follower HW %d, leader %d", round,
				follower.metadata.GetPartition("foo", 0).log.HighWatermark(), want)
			time.Sleep(10 * time.Millisecond)
		}
	}
}
