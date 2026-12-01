package liftbridge

import (
	"context"
	"fmt"
	proto "github.com/liftbridge-io/liftbridge/client/v3/api"
	"github.com/serialx/hashring"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// filterAPI answers FetchMetadata like the real server: all streams when the

// request lists none, otherwise only the requested ones.

type filterAPI struct {
	*mockAPI
	fmu     sync.Mutex
	streams map[string]*proto.StreamMetadata
	brokers []*proto.Broker
}

func (f *filterAPI) FetchMetadata(ctx context.Context, in *proto.FetchMetadataRequest) (*proto.FetchMetadataResponse, error) {
	f.mockAPI.mu.Lock()
	f.mockAPI.fetchMetadataRequests = append(f.mockAPI.fetchMetadataRequests, in)
	f.mockAPI.mu.Unlock()
	f.fmu.Lock()
	defer f.fmu.Unlock()
	resp := &proto.FetchMetadataResponse{Brokers: f.brokers}
	names := in.Streams
	if len(names) == 0 {
		for n := range f.streams {
			names = append(names, n)
		}
	}
	for _, n := range names {
		if s, ok := f.streams[n]; ok {
			resp.StreamMetadata = append(resp.StreamMetadata, s)
		} else {
			resp.StreamMetadata = append(resp.StreamMetadata, &proto.StreamMetadata{Name: n, Error: proto.StreamMetadata_UNKNOWN_STREAM})
		}
	}
	return resp, nil
}

func startFilterServer(t *testing.T) (*filterAPI, int, func()) {
	server := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime: 5 * time.Second, PermitWithoutStream: true}))
	api := &filterAPI{mockAPI: newMockAPI(), streams: map[string]*proto.StreamMetadata{}}
	proto.RegisterAPIServer(server, api)
	ms := &mockServer{Server: server, mockAPI: api.mockAPI, stopped: make(chan struct{})}
	port := ms.Start(t)
	api.brokers = []*proto.Broker{{Id: "b0", Host: "localhost", Port: int32(port)}}
	return api, port, func() { ms.Stop(t) }
}

func streamMD(name string, port int) *proto.StreamMetadata {
	return &proto.StreamMetadata{Name: name, Partitions: map[int32]*proto.PartitionMetadata{
		0: {Id: 0, Leader: "b0", Replicas: []string{"b0"}, Isr: []string{"b0"}}}}
}

// R1: a stream created after Connect (when another stream was already known)

// must be discoverable by Subscribe / partitioned publish.

func TestFailoverNewStreamDiscoverable(t *testing.T) {
	api, port, stop := startFilterServer(t)
	defer stop()
	api.streams["foo"] = streamMD("foo", port)
	api.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "bar"}})

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer c.Close()

	api.fmu.Lock()
	api.streams["bar"] = streamMD("bar", port)
	api.fmu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.Publish(ctx, "bar", []byte("x"), Key([]byte("k")), PartitionByKey(), AckPolicyLeader())
	require.NoError(t, err, "partitioned publish to a stream created after Connect")
}

func TestFailoverNewStreamSubscribe(t *testing.T) {
	api, port, stop := startFilterServer(t)
	defer stop()
	api.streams["foo"] = streamMD("foo", port)

	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer c.Close()

	api.fmu.Lock()
	api.streams["bar"] = streamMD("bar", port)
	api.fmu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = c.Subscribe(ctx, "bar", func(*Message, error) {})
	require.NoError(t, err, "subscribe to a stream created after Connect")
}

// R2: pick with an excluded broker that is no longer up, and another up one.

func TestFailoverPickExcludedDown(t *testing.T) {
	b := newBrokers(nil, nil, nil, nil, nil)
	a := &broker{addr: "A"}
	bb := &broker{addr: "B"}
	st := &ringState{
		ring:    hashring.NewWithWeights(map[string]int{"B": ringPoints}),
		up:      []*broker{bb},
		byAddr:  map[string]*broker{"A": a, "B": bb},
		changed: make(chan struct{}),
	}
	b.state.Store(st)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	got, err := b.pick(ctx, "foo", 0, map[*broker]uint64{a: 0}, 0)
	require.NoError(t, err, "B is up and not excluded")
	require.Equal(t, "B", got.addr)
}

// R3: a PublishAsync either returns an error or calls its handler exactly

// once, never both, while streams break.

func TestFailoverHandlerXorError(t *testing.T) {
	for _, nServers := range []int{1, 3} {
		t.Run(fmt.Sprintf("servers=%d", nServers), func(t *testing.T) {
			servers := make([]*mockServer, nServers)
			ports := make([]int, nServers)
			for i := range servers {
				servers[i] = newMockServer()
				ports[i] = servers[i].Start(t)
				defer servers[i].Stop(t)
			}
			for _, s := range servers {
				s.SetupMockFetchMetadataResponse(metadataFor(nil, ports...))
				s.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})
			}
			c, err := Connect([]string{fmt.Sprintf("localhost:%d", ports[0])}, AckWaitTime(2*time.Second))
			require.NoError(t, err)
			defer c.Close()

			stop := make(chan struct{})
			var bwg sync.WaitGroup
			bwg.Add(1)
			go func() {
				defer bwg.Done()
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					servers[i%nServers].BreakPublishAsync()
					time.Sleep(3 * time.Millisecond)
				}
			}()

			var both, double, noCall, okCount, errCount int64
			var wg sync.WaitGroup
			const N = 1000
			for i := 0; i < N; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					var calls int64
					called := make(chan struct{}, 4)
					err := c.PublishAsync(context.Background(), "foo", []byte("x"), func(_ *Ack, e error) {
						atomic.AddInt64(&calls, 1)
						called <- struct{}{}
					}, ToPartition(int32(i%16)), AckPolicyLeader())
					if err != nil {
						atomic.AddInt64(&errCount, 1)
						time.Sleep(3 * time.Second)
						if atomic.LoadInt64(&calls) > 0 {
							atomic.AddInt64(&both, 1)
						}
						return
					}
					atomic.AddInt64(&okCount, 1)
					select {
					case <-called:
					case <-time.After(5 * time.Second):
						atomic.AddInt64(&noCall, 1)
						return
					}
					time.Sleep(3 * time.Second)
					if atomic.LoadInt64(&calls) > 1 {
						atomic.AddInt64(&double, 1)
					}
				}(i)
			}
			wg.Wait()
			close(stop)
			bwg.Wait()
			t.Logf("ok=%d err=%d both=%d double=%d noCall=%d", okCount, errCount, both, double, noCall)
			require.Zero(t, both, "handler called AND error returned")
			require.Zero(t, double, "handler called twice")
			require.Zero(t, noCall, "handler never called")
		})
	}
}

// R4: no goroutines left after Close (owners, refresher, latency probes).

func TestFailoverNoGoroutineLeak(t *testing.T) {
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
	time.Sleep(200 * time.Millisecond)
	base := runtime.NumGoroutine()
	for i := 0; i < 5; i++ {
		c, err := Connect([]string{fmt.Sprintf("localhost:%d", ports[0])}, SelectionCriteria(Latency).opt())
		require.NoError(t, err)
		for j := 0; j < 10; j++ {
			_, err = c.Publish(context.Background(), "foo", []byte("x"), ToPartition(int32(j)), AckPolicyLeader())
			require.NoError(t, err)
		}
		servers[i%3].BreakPublishAsync()
		c.Close()
	}
	// Failed connects too.
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		_, err := ConnectCtx(ctx, []string{fmt.Sprintf("localhost:%d", closedPort(t))})
		cancel()
		require.Error(t, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && runtime.NumGoroutine() > base+2 {
		time.Sleep(100 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > base+2 {
		buf := make([]byte, 1<<20)
		buf = buf[:runtime.Stack(buf, true)]
		var mine []string
		for _, g := range strings.Split(string(buf), "\n\n") {
			if strings.Contains(g, "client/v3.") && !strings.Contains(g, "testing.tRunner") {
				mine = append(mine, g)
			}
		}
		t.Fatalf("goroutines: base=%d now=%d\n%s", base, n, strings.Join(mine, "\n\n"))
	}
}

func (s SelectionCriteria) opt() ClientOption {
	return func(o *ClientOptions) error { o.ServerSelection = s; return nil }
}

// R5: Close while every broker is down and publishes wait in pick.

func TestFailoverCloseWhilePublishesWait(t *testing.T) {
	server := newMockServer()
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port))
	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})
	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)}, AckWaitTime(30*time.Second))
	require.NoError(t, err)
	server.Stop(t)
	require.Eventually(t, func() bool { return len(c.(*client).brokers.state.Load().up) == 0 },
		5*time.Second, 10*time.Millisecond)
	var wg sync.WaitGroup
	errs := make(chan error, 50)
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c.Publish(context.Background(), "foo", []byte("x"), AckPolicyLeader())
			errs <- err
		}()
	}
	time.Sleep(300 * time.Millisecond)
	start := time.Now()
	c.Close()
	wg.Wait()
	require.Less(t, time.Since(start), 2*time.Second)
	close(errs)
	for err := range errs {
		require.ErrorIs(t, err, ErrClientClosed)
	}
}

// R6: every broker down, then back on the same ports.

func TestFailoverAllDownThenBack(t *testing.T) {
	servers := make([]*mockServer, 2)
	ports := make([]int, 2)
	for i := range servers {
		servers[i] = newMockServer()
		ports[i] = servers[i].Start(t)
	}
	for _, s := range servers {
		s.SetupMockFetchMetadataResponse(metadataFor(nil, ports...))
		s.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})
	}
	c, err := Connect([]string{fmt.Sprintf("localhost:%d", ports[0])}, AckWaitTime(500*time.Millisecond))
	require.NoError(t, err)
	defer c.Close()
	for _, s := range servers {
		s.Stop(t)
	}
	time.Sleep(3 * time.Second)
	for i := range servers {
		servers[i] = newMockServer()
		servers[i].StartOnPort(t, ports[i])
		defer servers[i].Stop(t)
		servers[i].SetupMockFetchMetadataResponse(metadataFor(nil, ports...))
		servers[i].SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})
	}
	start := time.Now()
	require.Eventually(t, func() bool {
		for p := int32(0); p < 8; p++ {
			if _, err := c.Publish(context.Background(), "foo", []byte("x"), ToPartition(p), AckPolicyLeader()); err != nil {
				return false
			}
		}
		return true
	}, 15*time.Second, 50*time.Millisecond)
	t.Logf("recovered in %s; up=%d", time.Since(start), len(c.(*client).brokers.state.Load().up))
	require.Eventually(t, func() bool { return len(c.(*client).brokers.state.Load().up) == 2 }, 10*time.Second, 50*time.Millisecond)
}

// R7: a broker whose PublishAsync is always rejected.

// R8: brokers that disagree on the broker list: a non-bootstrap broker is

// closed and recreated as refreshes alternate between them.

const certDir = "/private/tmp/claude-501/-Users-nacho-dev-basekick-labs-liftbridge/9b3de98d-1c20-40ee-a87e-70bc3c29e06b/scratchpad/wt-2b/server/configs/certs"

// Connect overshoots the caller's deadline by connectError's per-address probes.

func TestFailoverConnectOvershoot(t *testing.T) {
	addrs := []string{"10.255.255.1:9292", "10.255.255.2:9292", "10.255.255.3:9292"}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	_, err := ConnectCtx(ctx, addrs)
	took := time.Since(start)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, took, 1500*time.Millisecond, "ConnectCtx overshot its deadline")
}

func TestFailoverFetchesAfterConnect(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port))
	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)})
	require.NoError(t, err)
	defer c.Close()
	n0 := len(server.GetFetchMetadataRequests())
	time.Sleep(1500 * time.Millisecond)
	require.Equal(t, n0, len(server.GetFetchMetadataRequests()),
		"a refresh right after Connect duplicated Connect's fetch")
}

// Single broker: its publish stream breaks (server stays up). Publishes made
// right then should wait for the new stream (AckWaitTime), not fail at once.

func TestFailoverSingleBrokerBreakFailsFast(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port))
	server.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})
	c, err := Connect([]string{fmt.Sprintf("localhost:%d", port)}, AckWaitTime(5*time.Second))
	require.NoError(t, err)
	defer c.Close()
	counts := map[string]int{}
	var maxFail time.Duration
	var mu sync.Mutex
	for round := 0; round < 20; round++ {
		var wg sync.WaitGroup
		server.BreakPublishAsync()
		for i := 0; i < 50; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				start := time.Now()
				_, err := c.Publish(context.Background(), "foo", []byte("x"), AckPolicyLeader())
				mu.Lock()
				counts[fmt.Sprint(err)]++
				if err != nil && time.Since(start) > maxFail {
					maxFail = time.Since(start)
				}
				mu.Unlock()
			}()
		}
		wg.Wait()
		time.Sleep(1100 * time.Millisecond)
	}
	t.Logf("results: %v; slowest failure %s", counts, maxFail)
	// Publishes in flight when a stream breaks get ErrBrokerUnavailable;
	// the others wait for the new stream instead of failing.
	require.Zero(t, counts[ErrNoBrokers.Error()], "ErrNoBrokers while the broker was reconnecting")
}

// A non-bootstrap broker that goes down is dropped by the down-triggered

// refresh; when it comes back nothing triggers a refresh.

// Two brokers: one's publish stream breaks repeatedly while the other stays

// healthy. No publish should fail with ErrNoBrokers: one broker is always up.

func TestFailoverTwoBrokersNoBrokersError(t *testing.T) {
	s0, s1 := newMockServer(), newMockServer()
	p0, p1 := s0.Start(t), s1.Start(t)
	defer s0.Stop(t)
	defer s1.Stop(t)
	for _, s := range []*mockServer{s0, s1} {
		s.SetupMockFetchMetadataResponse(metadataFor(nil, p0, p1))
		s.SetupMockPublishAsyncResponse(&proto.PublishResponse{Ack: &proto.Ack{Stream: "foo"}})
	}
	c, err := Connect([]string{fmt.Sprintf("localhost:%d", p0), fmt.Sprintf("localhost:%d", p1)})
	require.NoError(t, err)
	defer c.Close()
	cl := c.(*client)
	require.Eventually(t, func() bool { return len(cl.brokers.state.Load().up) == 2 }, 5*time.Second, 10*time.Millisecond)
	counts := map[string]int{}
	var mu sync.Mutex
	for round := 0; round < 10; round++ {
		var wg sync.WaitGroup
		for i := 0; i < 100; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				err := c.PublishAsync(context.Background(), "foo", []byte("x"), func(*Ack, error) {}, ToPartition(int32(i%16)), AckPolicyLeader())
				mu.Lock()
				counts[fmt.Sprint(err)]++
				mu.Unlock()
			}(i)
			if i == 20 {
				s0.BreakPublishAsync()
			}
		}
		wg.Wait()
		time.Sleep(1200 * time.Millisecond)
	}
	t.Logf("PublishAsync returns: %v", counts)
	require.Zero(t, counts[ErrNoBrokers.Error()], "ErrNoBrokers while the other broker was up")
}

type fakePubStream struct {
	grpc.ClientStream
	send func(*proto.PublishRequest) error
}

func (f *fakePubStream) Send(r *proto.PublishRequest) error { return f.send(r) }

func (f *fakePubStream) Recv() (*proto.PublishResponse, error) { select {} }

// Deterministic: the stream a publish was tagged on breaks during its Send.

func TestFailoverTagBeforeSendDeterministic(t *testing.T) {
	for _, withB := range []bool{false, true} {
		c := &client{
			opts:        DefaultClientOptions(),
			ackContexts: make(map[string]*ackContext),
			closed:      make(chan struct{}),
			refresh:     make(chan struct{}, 1),
		}
		c.opts.AckWaitTime = 500 * time.Millisecond
		bs := newBrokers(nil, nil, c.ackReceived, c.streamFailed, nil)
		c.brokers = bs
		mk := func(addr string) *broker {
			b := &broker{addr: addr, brokers: bs, sendSlot: make(chan struct{}, 1), done: make(chan struct{})}
			b.gen = 1
			return b
		}
		a, b := mk("A"), mk("B")
		b.stream = &fakePubStream{send: func(*proto.PublishRequest) error { return nil }}
		a.stream = &fakePubStream{send: func(*proto.PublishRequest) error {
			// The stream breaks now: the owner fails its in-flight publishes.
			c.streamFailed(a, 1)
			if withB {
				b.up.Store(true)
				bs.rebuild()
			}
			return io.EOF
		}}
		a.up.Store(true)
		bs.all = map[string]*broker{"A": a, "B": b}
		bs.rebuild()

		var mu sync.Mutex
		var got []error
		err := c.PublishAsync(context.Background(), "foo", []byte("x"), func(_ *Ack, e error) {
			mu.Lock()
			got = append(got, e)
			mu.Unlock()
		}, AckPolicyLeader(), ToPartition(0))
		time.Sleep(700 * time.Millisecond)
		mu.Lock()
		t.Logf("B up=%v: PublishAsync returned %v; handler calls: %v", withB, err, got)
		mu.Unlock()
		if !withB {
			require.Error(t, err)
			require.Empty(t, got, "error returned AND handler called")
		} else {
			require.NoError(t, err)
			for _, e := range got {
				require.NotEqual(t, ErrBrokerUnavailable, e, "the failed send on A failed the publish that B carried")
			}
		}
	}
}

// Plan finding 18: bootstrap addresses are seeds only once metadata lists

// brokers. An alias of a listed broker must not become a second broker.

func TestFailoverBootstrapAlias(t *testing.T) {
	server := newMockServer()
	defer server.Stop(t)
	port := server.Start(t)
	server.SetupMockFetchMetadataResponse(metadataFor(nil, port)) // lists localhost:port
	c, err := Connect([]string{fmt.Sprintf("127.0.0.1:%d", port)})
	require.NoError(t, err)
	defer c.Close()
	time.Sleep(time.Second)
	st := c.(*client).brokers.state.Load()
	var addrs []string
	for a := range st.byAddr {
		addrs = append(addrs, a)
	}
	t.Logf("brokers=%v up=%d ring nodes=%d", addrs, len(st.up), st.ring.Size())
	// The alias is kept connected but out of the ring while the listed
	// broker is up: one server, one share of the ring.
	require.Equal(t, 1, st.ring.Size())
}
