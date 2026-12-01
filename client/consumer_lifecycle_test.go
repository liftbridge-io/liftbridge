package liftbridge

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	proto "github.com/liftbridge-io/liftbridge/client/v3/api"
)

// consumerTestServer is a mock server with a consumer group "group" whose
// coordinator is the server and which assigns partition 0 of stream foo.
func consumerTestServer(t *testing.T) (*mockServer, Client) {
	server := newMockServer()
	t.Cleanup(func() { server.Stop(t) })
	port := server.Start(t)
	partition := map[int32]*proto.PartitionMetadata{
		0: {Id: 0, Leader: "a", Replicas: []string{"a"}, Isr: []string{"a"}},
	}
	server.SetupMockFetchMetadataResponse(&proto.FetchMetadataResponse{
		Brokers: []*proto.Broker{{Id: "a", Host: "localhost", Port: int32(port)}},
		StreamMetadata: []*proto.StreamMetadata{
			{Name: "foo", Partitions: partition},
			{Name: "__cursors", Partitions: partition},
		},
		GroupMetadata: []*proto.ConsumerGroupMetadata{{GroupId: "group", Coordinator: "a", Epoch: 42}},
	})
	server.SetupMockJoinConsumerGroupResponse(&proto.JoinConsumerGroupResponse{
		Coordinator:        "a",
		Epoch:              42,
		ConsumerTimeout:    int64(time.Minute),
		CoordinatorTimeout: int64(time.Minute),
	})
	server.SetupMockFetchConsumerGroupAssignmentsResponse(&proto.FetchConsumerGroupAssignmentsResponse{
		Epoch:       42,
		Assignments: []*proto.PartitionAssignment{{Stream: "foo", Partitions: []int32{0}}},
	})
	server.SetupMockFetchCursorRequestsResponse(&proto.FetchCursorResponse{Offset: 2})
	server.SetupMockSubscribeMessages([]*proto.Message{{Offset: 3, Stream: "foo", Partition: 0}})
	server.SetupMockSetCursorResponse(&proto.SetCursorResponse{})
	server.SetupMockLeaveConsumerGroupResponse(&proto.LeaveConsumerGroupResponse{})

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	return server, c
}

// A handler may close its consumer.
func TestConsumerCloseFromHandler(t *testing.T) {
	server, c := consumerTestServer(t)
	cons, err := c.CreateConsumer("group", ConsumerID("consumer"))
	require.NoError(t, err)

	closed := make(chan error, 1)
	require.NoError(t, cons.Subscribe(context.Background(), []string{"foo"}, func(msg *Message, err error) {
		closed <- cons.Close()
	}))
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close called from a handler never returned")
	}
	require.Len(t, server.GetLeaveConsumerGroupRequests(), 1)
}

// The consumer is closed even if leaving the group fails.
func TestConsumerCloseWhenLeaveFails(t *testing.T) {
	server, c := consumerTestServer(t)
	server.SetupMockLeaveConsumerGroupError(status.Error(codes.Internal, "leave failed"))
	cons, err := c.CreateConsumer("group", ConsumerID("consumer"))
	require.NoError(t, err)
	require.NoError(t, cons.Subscribe(context.Background(), []string{"foo"}, func(*Message, error) {}))

	require.Error(t, cons.Close())
	err = cons.Subscribe(context.Background(), []string{"foo"}, func(*Message, error) {})
	require.EqualError(t, err, "consumer is closed")
}

// Cancelling the Subscribe context leaves the group, and the consumer can
// subscribe again.
func TestConsumerResubscribeAfterCancel(t *testing.T) {
	server, c := consumerTestServer(t)
	cons, err := c.CreateConsumer("group", ConsumerID("consumer"))
	require.NoError(t, err)

	for i := 1; i <= 2; i++ {
		got := make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		require.NoError(t, cons.Subscribe(ctx, []string{"foo"}, func(msg *Message, err error) {
			if msg != nil {
				select {
				case got <- struct{}{}:
				default:
				}
			}
		}))
		select {
		case <-got:
		case <-time.After(5 * time.Second):
			t.Fatalf("subscription %d got no message", i)
		}
		cancel()
		require.Eventually(t, func() bool { return len(server.GetLeaveConsumerGroupRequests()) == i },
			5*time.Second, 10*time.Millisecond, "cancel %d didn't leave the group", i)
	}
	require.Len(t, server.GetJoinConsumerGroupRequests(), 2)
	require.NoError(t, cons.Close())
	require.Len(t, server.GetLeaveConsumerGroupRequests(), 2, "Close left again after the cancel")
}

// A subscription that ends with an error (here the partition was paused) is
// replaced at the next reconcile instead of staying dead.
func TestConsumerDeadSubscriptionResubscribes(t *testing.T) {
	server, c := consumerTestServer(t)
	server.SetAutoClearError()
	server.SetupMockSubscribeAsyncError(status.Error(codes.FailedPrecondition, "partition paused"))

	cons, err := c.CreateConsumer("group", ConsumerID("consumer"),
		FetchAssignmentsInterval(func(time.Duration) time.Duration { return 100 * time.Millisecond }))
	require.NoError(t, err)
	defer cons.Close()
	var paused atomic.Int32
	require.NoError(t, cons.Subscribe(context.Background(), []string{"foo"}, func(msg *Message, err error) {
		if err != nil {
			paused.Add(1)
		}
	}))

	require.Eventually(t, func() bool { return len(server.GetSubscribeRequests()) >= 2 },
		5*time.Second, 20*time.Millisecond, "the paused subscription was never replaced")
	require.Equal(t, int32(1), paused.Load())
}

// No handler call is admitted once Close has started.
func TestConsumerNoHandlerAfterClose(t *testing.T) {
	_, c := consumerTestServer(t)
	cons, err := c.CreateConsumer("group", ConsumerID("consumer"))
	require.NoError(t, err)
	var calls atomic.Int32
	got := make(chan struct{}, 1)
	require.NoError(t, cons.Subscribe(context.Background(), []string{"foo"}, func(msg *Message, err error) {
		calls.Add(1)
		select {
		case got <- struct{}{}:
		default:
		}
	}))
	<-got
	require.NoError(t, cons.Close())
	n := calls.Load()
	time.Sleep(300 * time.Millisecond)
	require.Equal(t, n, calls.Load(), "a handler call after Close returned")
}
