package server

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	lift "github.com/liftbridge-io/go-liftbridge/v2"
	api "github.com/liftbridge-io/liftbridge-api/v2/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/liftbridge-io/liftbridge/server/commitlog"
)

// Ensure the fence hands a restarted leader's epoch to the ISR member with the
// longest log (comparing (epoch, end): a member with more of an earlier epoch
// counts when this server has nothing of a later one), leads in a new epoch
// when it's the longest, and waits for every member to answer unless it has
// waited long enough.
func TestDecideFence(t *testing.T) {
	m := func(id string, epoch uint64, end int64) memberEnd {
		return memberEnd{id: id, answered: true, logEnd: logEnd{epoch, end}}
	}
	for _, tc := range []struct {
		name         string
		own          logEnd
		members      []memberEnd
		waitedEnough bool
		action       fenceAction
		candidate    string
	}{
		{"alone", logEnd{5, 9}, nil, false, fenceBump, ""},
		{"members shorter", logEnd{5, 9}, []memberEnd{m("b", 5, 7), m("c", 5, 9)}, false, fenceBump, ""},
		{"longest member takes over", logEnd{5, 5}, []memberEnd{m("b", 5, 7), m("c", 5, 9)}, false, fenceHandOff, "c"},
		{"member with more of an earlier epoch", logEnd{3, 89}, []memberEnd{m("b", 3, 100)}, false, fenceHandOff, "b"},
		{"member with a later epoch this server lost", logEnd{3, 89}, []memberEnd{m("b", 5, 80)}, false, fenceHandOff, "b"},
		{"member with less of an earlier epoch", logEnd{5, 9}, []memberEnd{m("b", 3, 100)}, false, fenceBump, ""},
		{"member without any epoch", logEnd{3, 9}, []memberEnd{m("b", 0, 20)}, false, fenceBump, ""},
		{"unanswered member", logEnd{5, 9}, []memberEnd{{id: "b"}}, false, fenceWait, ""},
		{"unanswered member, longer one answered", logEnd{5, 5}, []memberEnd{{id: "b"}, m("c", 5, 9)}, false, fenceWait, ""},
		{"unanswered member, waited enough", logEnd{5, 9}, []memberEnd{{id: "b"}}, true, fenceBump, ""},
		{"unanswered member, waited enough, longer answered", logEnd{5, 5}, []memberEnd{{id: "b"}, m("c", 5, 9)}, true, fenceHandOff, "c"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			action, candidate := decideFence(tc.own, tc.members, tc.waitedEnough)
			require.Equal(t, tc.action, action)
			require.Equal(t, tc.candidate, candidate)
		})
	}
}

// Ensure a leader change from the leader to itself (a bump) passes the
// precondition and, applied, keeps the leader in a new leader epoch, while a
// change to the leader requested by someone else is still refused.
func TestLeaderBump(t *testing.T) {
	s, p := newCommitSafetyServer(t)
	m := s.metadata

	bump := changeLeaderOp("a", "a", 5)
	require.NoError(t, m.checkChangeLeaderPreconditions(bump))
	require.Nil(t, applyTestOp(t, s, bump, 10))
	requireLeader(t, p, "a", 10)

	// A stale bump (earlier epoch) is skipped.
	_, ok := applyTestOp(t, s, changeLeaderOp("a", "a", 5), 11).(*opSkipped)
	require.True(t, ok)
	requireLeader(t, p, "a", 10)

	// A bump for an earlier leader epoch is refused.
	require.Error(t, m.checkChangeLeaderPreconditions(changeLeaderOp("a", "a", 5)))
}

// Ensure a single-replica partition (nobody to diverge from) isn't fenced: a
// server restarted while leading it leads it again and takes writes.
func TestRestartedSingleReplicaLeaderLeads(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	s1 := runServerWithConfig(t, config)
	getMetadataLeader(t, 10*time.Second, s1)
	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, client.CreateStream(context.Background(), "foo", "foo"))
	_, err = client.Publish(context.Background(), "foo", []byte("before"), lift.AckPolicyAll())
	require.NoError(t, err)
	client.Close()
	_, before := s1.metadata.GetPartition("foo", 0).GetLeader()
	s1.Stop()

	s1 = runServerWithConfig(t, config)
	defer s1.Stop()
	deadline := time.Now().Add(10 * time.Second)
	for {
		p := s1.metadata.GetPartition("foo", 0)
		if p != nil && p.IsLeader() {
			_, epoch := p.GetLeader()
			require.Equal(t, before, epoch)
			break
		}
		require.True(t, time.Now().Before(deadline), "restarted server never led again")
		time.Sleep(20 * time.Millisecond)
	}
	client, err = lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = client.Publish(ctx, "foo", []byte("after"), lift.AckPolicyAll())
	require.NoError(t, err)
}

// Ensure a leader that lost the tail of its log while down (writes aren't
// fsynced) and restarts before being failed over hands the partition off to
// a follower whose log has more, so no acknowledged message is lost.
func TestRestartedLeaderWithLostTailHandsOff(t *testing.T) {
	servers, leader, name := startHandoffCluster(t, 20, func(c *Config) {
		c.Clustering.ShutdownHandoffTimeout = 0 // Restart as if it crashed
	})
	waitForISR(t, 10*time.Second, name, 0, 3, servers...)
	require.NoError(t, leader.Stop())

	// Lose the last 5 messages of its log.
	dir := filepath.Join(leader.config.DataDir, "streams", name, "0")
	l, err := commitlog.New(commitlog.Options{Path: dir})
	require.NoError(t, err)
	end := l.NewestOffset()
	require.NoError(t, l.Truncate(end-4))
	require.NoError(t, l.Close())

	restarted := runServerWithConfig(t, leader.config)
	t.Cleanup(func() { restarted.Stop() })
	var others []*Server
	for _, s := range servers {
		if s != leader {
			others = append(others, s)
		}
	}
	newLeader := getPartitionLeader(t, 10*time.Second, name, 0, others...)
	require.NotNil(t, newLeader)

	// Every acknowledged message is on the new leader.
	conn, err := grpc.Dial(fmt.Sprintf("localhost:%d", newLeader.config.Port), grpc.WithInsecure())
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sub, err := api.NewAPIClient(conn).Subscribe(ctx, &api.SubscribeRequest{
		Stream: name, StartPosition: api.StartPosition_EARLIEST,
	})
	require.NoError(t, err)
	_, err = sub.Recv()
	require.NoError(t, err)
	for i := 0; i < 20; i++ {
		msg, err := sub.Recv()
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("m%d", i), string(msg.Value))
	}

	// The restarted server follows and gets back what it lost.
	want := newLeader.metadata.GetPartition(name, 0).log.NewestOffset()
	deadline := time.Now().Add(10 * time.Second)
	for restarted.metadata.GetPartition(name, 0).log.NewestOffset() != want {
		require.True(t, time.Now().Before(deadline), "restarted server didn't catch up")
		time.Sleep(20 * time.Millisecond)
	}
}

// Ensure a restarted leader whose HW is past its log end (it lost messages it
// had committed, and nobody else has them) lowers the HW to its log end before
// leading in a new epoch, so new messages at those offsets don't look
// committed before they are.
func TestRestartedLeaderLowersHWPastLogEnd(t *testing.T) {
	defer cleanupStorage(t)
	config := getTestConfig("a", true, 5050)
	s1 := runServerWithConfig(t, config)
	getMetadataLeader(t, 10*time.Second, s1)
	client, err := lift.Connect([]string{"localhost:5050"})
	require.NoError(t, err)
	require.NoError(t, client.CreateStream(context.Background(), "foo", "foo"))
	for i := 0; i < 10; i++ {
		_, err = client.Publish(context.Background(), "foo", []byte("m"), lift.AckPolicyAll())
		require.NoError(t, err)
	}
	client.Close()
	s1.Stop()

	// Lose the tail; the HW checkpoint still says 9.
	dir := filepath.Join(config.DataDir, "streams", "foo", "0")
	l, err := commitlog.New(commitlog.Options{Path: dir})
	require.NoError(t, err)
	require.NoError(t, l.Truncate(5))
	require.Equal(t, int64(9), l.HighWatermark())
	require.NoError(t, l.Close())

	s1 = runServerWithConfig(t, config)
	defer s1.Stop()
	deadline := time.Now().Add(10 * time.Second)
	for {
		p := s1.metadata.GetPartition("foo", 0)
		if p != nil && p.IsLeader() {
			require.Equal(t, p.log.NewestOffset(), p.log.HighWatermark())
			return
		}
		require.True(t, time.Now().Before(deadline), "restarted server never led again")
		time.Sleep(20 * time.Millisecond)
	}
}

// Ensure a leader restarted without losing anything (no ISR member has more of
// its log) keeps the partition, in a new leader epoch, and takes writes.
func TestRestartedLeaderBumpsEpoch(t *testing.T) {
	servers, leader, name := startHandoffCluster(t, 10, func(c *Config) {
		c.Clustering.ShutdownHandoffTimeout = 0 // Restart as if it crashed
	})
	waitForISR(t, 10*time.Second, name, 0, 3, servers...)
	_, before := leader.metadata.GetPartition(name, 0).GetLeader()
	require.NoError(t, leader.Stop())

	restarted := runServerWithConfig(t, leader.config)
	t.Cleanup(func() { restarted.Stop() })
	deadline := time.Now().Add(10 * time.Second)
	for {
		p := restarted.metadata.GetPartition(name, 0)
		if p != nil && p.IsLeader() {
			_, epoch := p.GetLeader()
			require.Greater(t, epoch, before, "led again in the same epoch")
			break
		}
		require.True(t, time.Now().Before(deadline), "restarted server never led again")
		time.Sleep(20 * time.Millisecond)
	}
	require.NoError(t, publishAckAll(t, restarted, name))
}
