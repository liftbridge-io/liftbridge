package liftbridge

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	proto "github.com/liftbridge-io/liftbridge/client/v3/api"
)

// metadataFor returns metadata listing one broker per port (ids b0, b1, ...)
// and, if partition is set, stream "foo" with that partition.
func metadataFor(partition *proto.PartitionMetadata, ports ...int) *proto.FetchMetadataResponse {
	resp := &proto.FetchMetadataResponse{}
	for i, p := range ports {
		resp.Brokers = append(resp.Brokers, &proto.Broker{Id: fmt.Sprintf("b%d", i), Host: "localhost", Port: int32(p)})
	}
	if partition != nil {
		resp.StreamMetadata = []*proto.StreamMetadata{{
			Name:       "foo",
			Partitions: map[int32]*proto.PartitionMetadata{partition.Id: partition},
		}}
	}
	return resp
}

// A server lists only the brokers it can reach, while partitions still name
// the others as replicas or ISR members: those must be skipped, not turned
// into nil brokers (reading from an ISR replica used to panic).
func TestMetadataWithUnlistedBrokers(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(&proto.PartitionMetadata{
		Id: 0, Leader: "b0", Replicas: []string{"b0", "gone"}, Isr: []string{"b0", "gone"},
	}, port))

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer c.Close()
	cl := c.(*client)

	for i := 0; i < 50; i++ {
		addr, err := cl.metadata.getAddrForPartition("foo", 0, true)
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("localhost:%d", port), addr)
	}
	partition := cl.metadata.get().GetStream("foo").GetPartition(0)
	require.Len(t, partition.Replicas(), 1)
	require.Len(t, partition.ISR(), 1)

	// No known ISR member at all: read from the leader.
	server.SetupMockFetchMetadataResponse(metadataFor(&proto.PartitionMetadata{
		Id: 0, Leader: "b0", Replicas: []string{"b0", "gone"}, Isr: []string{"gone"},
	}, port))
	_, err = cl.updateMetadata(context.Background())
	require.NoError(t, err)
	addr, err := cl.metadata.getAddrForPartition("foo", 0, true)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("localhost:%d", port), addr)
}

// A PublishAsync that returns an error must never call its handler, not even
// when the ack timeout fires later.
func TestPublishAsyncErrorDoesNotCallHandler(t *testing.T) {
	server := newMockServer()
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port))

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)}, AckWaitTime(200*time.Millisecond))
	require.NoError(t, err)
	defer c.Close()

	// The broker goes away: sends fail on its dead stream.
	server.Stop(t)
	time.Sleep(500 * time.Millisecond)

	called := make(chan error, 1)
	err = c.PublishAsync(context.Background(), "foo", []byte("x"), func(ack *Ack, err error) {
		called <- err
	}, AckPolicyLeader())
	require.Error(t, err)

	select {
	case err := <-called:
		t.Fatalf("handler called after PublishAsync returned an error: %v", err)
	case <-time.After(600 * time.Millisecond):
	}
}

// Publishing with a closed client fails at once.
func TestPublishAfterClose(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port))

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	require.NoError(t, c.Close())

	_, err = c.Publish(context.Background(), "foo", []byte("x"))
	require.Equal(t, ErrClientClosed, err)
}

// Close must not deadlock with ack handlers that publish: the ack goroutine
// delivering them used to wait on locks Close held.
func TestCloseWithPublishingAckHandler(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port))
	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})

	for i := 0; i < 20; i++ {
		c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
		require.NoError(t, err)
		var handler AckHandler
		handler = func(*Ack, error) {
			// Keep publishing from the ack handler.
			_ = c.PublishAsync(context.Background(), "foo", []byte("x"), handler, AckPolicyLeader())
		}
		for j := 0; j < 8; j++ {
			require.NoError(t, c.PublishAsync(context.Background(), "foo", []byte("x"), handler, AckPolicyLeader()))
		}
		time.Sleep(20 * time.Millisecond)

		done := make(chan struct{})
		go func() {
			c.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("Close deadlocked on iteration %d", i)
		}
	}
}

// An ack handler may close the client.
func TestCloseFromAckHandler(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port))
	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)

	done := make(chan struct{})
	require.NoError(t, c.PublishAsync(context.Background(), "foo", []byte("x"), func(*Ack, error) {
		c.Close()
		close(done)
	}, AckPolicyLeader()))

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close called from an ack handler never returned")
	}
}

// When the publish stream breaks, the client replaces the broker's
// connection, which ends the subscriptions sharing it with Canceled. They
// must resubscribe instead of ending silently.
func TestSubscribeResubscribesWhenConnectionReplaced(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(&proto.PartitionMetadata{
		Id: 0, Leader: "b0", Replicas: []string{"b0"}, Isr: []string{"b0"},
	}, port))
	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer c.Close()

	errs := make(chan error, 10)
	require.NoError(t, c.Subscribe(context.Background(), "foo", func(msg *Message, err error) {
		if err != nil {
			errs <- err
		}
	}))
	require.Eventually(t, func() bool { return len(server.GetSubscribeRequests()) == 1 },
		5*time.Second, 10*time.Millisecond)

	server.BreakPublishAsync()

	require.Eventually(t, func() bool { return len(server.GetSubscribeRequests()) >= 2 },
		10*time.Second, 50*time.Millisecond, "the subscription didn't resubscribe")
	select {
	case err := <-errs:
		t.Fatalf("handler got an error instead of a resubscribe: %v", err)
	default:
	}

	// Publishing works on the new connection.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.Publish(ctx, "foo", []byte("x"), AckPolicyLeader())
	require.NoError(t, err)
}

// The ack timeout runs from the publish call: time spent waiting to send
// counts (a publish must not outlive its timeout by the send wait).
func TestAckTimeoutIncludesSendWait(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port))
	// No PublishAsync response: the ack never comes.

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)}, AckWaitTime(400*time.Millisecond))
	require.NoError(t, err)
	defer c.Close()

	// Hold the stream's send slot for 300ms, as a concurrent send would.
	g, err := c.(*client).brokers.GetGrpcClient("foo", 0)
	require.NoError(t, err)
	g.sendSlot <- struct{}{}
	go func() {
		time.Sleep(300 * time.Millisecond)
		<-g.sendSlot
	}()

	start := time.Now()
	_, err = c.Publish(context.Background(), "foo", []byte("x"), AckPolicyLeader())
	require.Equal(t, ErrAckTimeout, err)
	require.Less(t, time.Since(start), 600*time.Millisecond)
}

// A subscription whose connection keeps getting replaced right after it
// resubscribes backs off instead of resubscribing in a tight loop.
func TestResubscribeBacksOff(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(&proto.PartitionMetadata{
		Id: 0, Leader: "b0", Replicas: []string{"b0"}, Isr: []string{"b0"},
	}, port))

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Subscribe(context.Background(), "foo", func(*Message, error) {}))

	// Every PublishAsync stream now fails at once: the client keeps
	// replacing the connection, which cancels the subscription each time.
	server.SetupMockPublishAsyncError(status.Error(codes.Unavailable, "unavailable"))
	server.BreakPublishAsync()

	time.Sleep(3 * time.Second)
	n := len(server.GetSubscribeRequests())
	require.Less(t, n, 20, "resubscribed %d times in 3s", n)
}
