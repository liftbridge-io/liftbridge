package liftbridge

import (
	"context"
	"fmt"
	"net"
	"sync"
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
		addr, err := cl.metadata.getAddrForPartition("foo", 0, true, nil)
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
	addr, err := cl.metadata.getAddrForPartition("foo", 0, true, nil)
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

// When a broker's publish stream breaks, its connection is kept: the
// subscriptions on it continue undisturbed, and publishing resumes once the
// stream is reopened.
func TestPublishStreamBreakKeepsSubscriptions(t *testing.T) {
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

	// Publishing resumes on a new stream. A publish in flight on the broken
	// stream fails at once with ErrBrokerUnavailable (outcome unknown): retry
	// as a caller would.
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := c.Publish(ctx, "foo", []byte("x"), AckPolicyLeader())
		if err != nil {
			require.ErrorIs(t, err, ErrAckTimeout)
		}
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)

	time.Sleep(200 * time.Millisecond)
	require.Len(t, server.GetSubscribeRequests(), 1, "the subscription was disturbed")
	select {
	case err := <-errs:
		t.Fatalf("subscription handler got an error: %v", err)
	default:
	}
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
	b, err := c.(*client).brokers.pick(context.Background(), "foo", 0, nil, time.Second)
	require.NoError(t, err)
	b.sendSlot <- struct{}{}
	go func() {
		time.Sleep(300 * time.Millisecond)
		<-b.sendSlot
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

// Cancelling the context given to ConnectCtx after it returns doesn't affect
// the client: connections and streams have their own lifetime.
func TestConnectCtxCancelKeepsClient(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port))
	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	c, err := ConnectCtx(ctx, []string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer c.Close()
	cancel()
	time.Sleep(100 * time.Millisecond)

	for i := 0; i < 3; i++ {
		pctx, pcancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err = c.Publish(pctx, "foo", []byte("x"), AckPolicyLeader())
		pcancel()
		require.NoError(t, err)
	}
}

// A broker that dies and comes back on the same address is used again: its
// connection reconnects and a new publish stream is opened.
func TestBrokerRestartRecovers(t *testing.T) {
	server := newMockServer()
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port))
	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer c.Close()
	_, err = c.Publish(context.Background(), "foo", []byte("x"), AckPolicyLeader())
	require.NoError(t, err)

	server.Stop(t)
	time.Sleep(500 * time.Millisecond)
	server2 := newMockServer()
	server2.StartOnPort(t, port)
	defer server2.Stop(t)
	server2.SetupMockFetchMetadataResponse(metadataFor(nil, port))
	server2.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})

	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		_, err := c.Publish(ctx, "foo", []byte("x"), AckPolicyLeader())
		return err == nil
	}, 10*time.Second, 50*time.Millisecond, "publishing never recovered after the broker restarted")
}

// Connect succeeds when some bootstrap addresses are dead, and publishes go
// through the live broker.
func TestConnectWithDeadBootstrapAddress(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port))
	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})

	dead := closedPort(t)
	start := time.Now()
	c, err := Connect([]string{fmt.Sprintf("localhost:%d", dead), fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer c.Close()
	require.Less(t, time.Since(start), 3*time.Second)

	// Every stream partition hashes to a live broker.
	for i := int32(0); i < 20; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err = c.Publish(ctx, "foo", []byte("x"), ToPartition(i), AckPolicyLeader())
		cancel()
		require.NoError(t, err)
	}
}

// With no reachable broker, Connect reports why (the connection error), not
// just a timeout.
func TestConnectReportsConnectionError(t *testing.T) {
	dead := closedPort(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := ConnectCtx(ctx, []string{fmt.Sprintf("localhost:%d", dead)})
	require.Error(t, err)
	// The caller's deadline ended first: its error.
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Without a deadline, the internal limit applies and the cause is given.
	start := time.Now()
	_, err = Connect([]string{fmt.Sprintf("localhost:%d", dead)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "refused")
	require.Less(t, time.Since(start), defaultConnectTimeout+3*time.Second)
}

// closedPort returns a local port nothing listens on.
func closedPort(t *testing.T) int {
	l, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())
	return port
}

// freezeProxy forwards TCP connections to target until frozen: then it stops
// forwarding without closing anything, like a frozen process or a broken
// network path.
type freezeProxy struct {
	listener net.Listener
	frozen   chan struct{}
}

func newFreezeProxy(t *testing.T, target string) *freezeProxy {
	l, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	p := &freezeProxy{listener: l, frozen: make(chan struct{})}
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			go p.pipe(in, out)
			go p.pipe(out, in)
		}
	}()
	t.Cleanup(func() { l.Close() })
	return p
}

func (p *freezeProxy) pipe(dst, src net.Conn) {
	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if err != nil {
			dst.Close()
			return
		}
		select {
		case <-p.frozen:
			// Swallow everything, and never close.
			continue
		default:
		}
		if _, err := dst.Write(buf[:n]); err != nil {
			src.Close()
			return
		}
	}
}

func (p *freezeProxy) port() int { return p.listener.Addr().(*net.TCPAddr).Port }

// A broker that stops answering without closing its connection is detected by
// keepalive (about 15s: gRPC pings at most every 10s, then waits 5s), taken
// out of use, and its in-flight publishes fail with ErrBrokerUnavailable.
func TestFrozenBrokerDetected(t *testing.T) {
	if testing.Short() {
		t.Skip("takes about 20s")
	}
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	proxy := newFreezeProxy(t, fmt.Sprintf("localhost:%d", port))
	server.SetupMockFetchMetadataResponse(metadataFor(nil, proxy.port()))
	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", proxy.port())})
	require.NoError(t, err)
	defer c.Close()
	_, err = c.Publish(context.Background(), "foo", []byte("x"), AckPolicyLeader())
	require.NoError(t, err)

	close(proxy.frozen)
	start := time.Now()
	acked := make(chan error, 1)
	require.NoError(t, c.PublishAsync(context.Background(), "foo", []byte("x"), func(_ *Ack, err error) {
		acked <- err
	}, AckPolicyLeader(), func(o *MessageOptions) { o.CorrelationID = "frozen" }))

	// The default ack timeout (5s) fires first.
	select {
	case err := <-acked:
		require.ErrorIs(t, err, ErrAckTimeout)
	case <-time.After(10 * time.Second):
		t.Fatal("no ack timeout")
	}
	// Keepalive takes the broker down.
	require.Eventually(t, func() bool {
		return len(c.(*client).brokers.state.Load().up) == 0
	}, 25*time.Second, 100*time.Millisecond, "the frozen broker was never detected")
	t.Logf("frozen broker detected after %s", time.Since(start).Round(time.Second))
}

// Metadata refreshes, brokers going up and down, publishes and Close all race
// without deadlocking (run with -race).
func TestBrokersConcurrency(t *testing.T) {
	servers := make([]*mockServer, 3)
	ports := make([]int, 3)
	for i := range servers {
		servers[i] = newMockServer()
		ports[i] = servers[i].Start(t)
		defer servers[i].Stop(t)
	}
	for _, s := range servers {
		s.SetupMockFetchMetadataResponse(metadataFor(nil, ports...))
		s.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})
	}

	for iter := 0; iter < 10; iter++ {
		c, err := Connect([]string{fmt.Sprintf("localhost:%d", ports[0])},
			AckWaitTime(200*time.Millisecond))
		require.NoError(t, err)
		cl := c.(*client)

		stop := make(chan struct{})
		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					switch w {
					case 0: // refreshes
						ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
						cl.updateMetadata(ctx)
						cancel()
					case 1: // publish stream breaks (brokers go down and up)
						servers[i%3].BreakPublishAsync()
						time.Sleep(20 * time.Millisecond)
					default: // publishes
						_ = c.PublishAsync(context.Background(), "foo", []byte("x"),
							func(*Ack, error) {}, ToPartition(int32(i%8)), AckPolicyLeader())
					}
				}
			}(w)
		}
		time.Sleep(300 * time.Millisecond)
		done := make(chan struct{})
		go func() {
			c.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("Close deadlocked on iteration %d", iter)
		}
		close(stop)
		wg.Wait()
	}
}
