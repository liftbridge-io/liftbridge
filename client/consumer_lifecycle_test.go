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

func fastAssignments(time.Duration) time.Duration { return 100 * time.Millisecond }

// A readonly partition read to its end isn't subscribed to again, and its
// last offset is committed.
func TestConsumerReadonlyEnd(t *testing.T) {
	server, c := consumerTestServer(t)
	server.SetupMockSubscribeMessages([]*proto.Message{
		{Offset: 3, Stream: "foo", Partition: 0},
		{Offset: 4, Stream: "foo", Partition: 0},
		{Offset: 5, Stream: "foo", Partition: 0},
	})
	server.SetupMockSubscribeTrailingError(status.Error(codes.ResourceExhausted, "Stop offset reached"))
	cons, err := c.CreateConsumer("group", ConsumerID("consumer"), FetchAssignmentsInterval(fastAssignments))
	require.NoError(t, err)
	var errs atomic.Int32
	require.NoError(t, cons.Subscribe(context.Background(), []string{"foo"}, func(msg *Message, err error) {
		if err != nil {
			errs.Add(1)
		}
	}))
	time.Sleep(time.Second)
	require.NoError(t, cons.Close())

	require.Len(t, server.GetSubscribeRequests(), 1, "a readonly partition read to its end was subscribed to again")
	require.Equal(t, int32(1), errs.Load())
	cursors := server.GetSetCursorRequests()
	require.NotEmpty(t, cursors)
	require.Equal(t, int64(5), cursors[len(cursors)-1].Offset)
}

// A subscription that ends after consuming (here the partition was paused) is
// replaced by one starting after what it consumed, even if that wasn't
// committed yet.
func TestConsumerReplacementStartsAfterConsumed(t *testing.T) {
	server, c := consumerTestServer(t)
	server.SetAutoClearError()
	server.SetupMockSubscribeTrailingError(status.Error(codes.FailedPrecondition, "partition paused"))
	cons, err := c.CreateConsumer("group", ConsumerID("consumer"),
		FetchAssignmentsInterval(fastAssignments), AutoCheckpoint(time.Hour))
	require.NoError(t, err)
	defer cons.Close()
	require.NoError(t, cons.Subscribe(context.Background(), []string{"foo"}, func(*Message, error) {}))

	require.Eventually(t, func() bool { return len(server.GetSubscribeRequests()) >= 2 },
		5*time.Second, 20*time.Millisecond)
	second := server.GetSubscribeRequests()[1]
	require.Equal(t, proto.StartPosition_OFFSET, second.StartPosition)
	require.Equal(t, int64(4), second.StartOffset, "the replacement must start after offset 3, consumed but not committed")
}

// A second, concurrent Close returns once the group was left, not before.
func TestConsumerConcurrentClose(t *testing.T) {
	server, c := consumerTestServer(t)
	server.SetLeaveDelay(300 * time.Millisecond)
	cons, err := c.CreateConsumer("group", ConsumerID("consumer"))
	require.NoError(t, err)
	require.NoError(t, cons.Subscribe(context.Background(), []string{"foo"}, func(*Message, error) {}))

	done := make(chan int, 2)
	for i := 0; i < 2; i++ {
		go func() {
			cons.Close()
			done <- len(server.GetLeaveConsumerGroupRequests())
		}()
	}
	for i := 0; i < 2; i++ {
		require.Equal(t, 1, <-done, "a Close returned before the group was left")
	}
}

// Subscribe waits for a previous subscription's teardown within its own
// context.
func TestConsumerSubscribeWaitHonorsContext(t *testing.T) {
	server, c := consumerTestServer(t)
	server.SetLeaveDelay(3 * time.Second)
	cons, err := c.CreateConsumer("group", ConsumerID("consumer"))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, cons.Subscribe(ctx, []string{"foo"}, func(*Message, error) {}))
	cancel()

	sctx, scancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer scancel()
	start := time.Now()
	err = cons.Subscribe(sctx, []string{"foo"}, func(*Message, error) {})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), time.Second)
}

// When leaving the group failed at a cancel, Close tries again.
func TestConsumerCloseRetriesFailedLeave(t *testing.T) {
	server, c := consumerTestServer(t)
	server.SetAutoClearError()
	server.SetupMockLeaveConsumerGroupError(status.Error(codes.Internal, "leave failed"))
	cons, err := c.CreateConsumer("group", ConsumerID("consumer"))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, cons.Subscribe(ctx, []string{"foo"}, func(*Message, error) {}))
	cancel()
	require.Eventually(t, func() bool { return len(server.GetLeaveConsumerGroupRequests()) == 1 },
		5*time.Second, 10*time.Millisecond)

	require.NoError(t, cons.Close())
	require.Len(t, server.GetLeaveConsumerGroupRequests(), 2)
}

// Checkpoint after the subscription was cancelled reports it.
func TestConsumerCheckpointAfterCancel(t *testing.T) {
	_, c := consumerTestServer(t)
	cons, err := c.CreateConsumer("group", ConsumerID("consumer"))
	require.NoError(t, err)
	defer cons.Close()
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, cons.Subscribe(ctx, []string{"foo"}, func(*Message, error) {}))
	cancel()
	require.Error(t, cons.Checkpoint(context.Background()))
}

// After an epoch change, a readonly partition already read to its end is
// tried once more (the server reports its end) and then left alone.
func TestConsumerReadonlyEndAfterEpochChange(t *testing.T) {
	server, c := consumerTestServer(t)
	server.SetupMockSubscribeTrailingError(status.Error(codes.ResourceExhausted, "End of readonly partition"))
	cons, err := c.CreateConsumer("group", ConsumerID("consumer"), FetchAssignmentsInterval(fastAssignments))
	require.NoError(t, err)
	defer cons.Close()
	require.NoError(t, cons.Subscribe(context.Background(), []string{"foo"}, func(*Message, error) {}))
	require.Eventually(t, func() bool { return len(server.GetSubscribeRequests()) == 1 },
		5*time.Second, 10*time.Millisecond)
	time.Sleep(300 * time.Millisecond)

	server.SetupMockSubscribeError(status.Error(codes.ResourceExhausted, "End of readonly partition"))
	server.SetupMockFetchConsumerGroupAssignmentsResponse(&proto.FetchConsumerGroupAssignmentsResponse{
		Epoch:       43,
		Assignments: []*proto.PartitionAssignment{{Stream: "foo", Partitions: []int32{0}}},
	})
	time.Sleep(time.Second)
	require.Len(t, server.GetSubscribeRequests(), 2, "the ended readonly partition kept being subscribed to")
	require.Equal(t, int64(4), server.GetSubscribeRequests()[1].StartOffset)
}
