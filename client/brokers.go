package liftbridge

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	proto "github.com/liftbridge-io/liftbridge/client/v3/api"
	"github.com/serialx/hashring"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

// ringPoints is the number of points each broker has on the publish hashring,
// so that the keys of a broker that goes down spread over all the others.
const ringPoints = 64

// errBrokerDown is returned when sending to a broker that has no working
// publish stream right now.
var errBrokerDown = errors.New("broker unavailable")

type ackReceivedFunc func(*proto.PublishResponse)

type brokerStatus struct {
	PartitionCount   int32
	LastKnownLatency time.Duration
}

// ringState is an immutable view of the brokers: published atomically, read
// without locks. changed is closed when a newer view replaces it.
type ringState struct {
	ring    *hashring.HashRing // up publish brokers (see rebuildLocked), by address
	up      []*broker          // the brokers on the ring, sorted by address
	live    []*broker          // every up broker, for RPCs (bootstrap aliases included)
	byAddr  map[string]*broker // every broker, up or not
	changed chan struct{}
}

// brokers holds a connection to each known broker. Connections are owned by
// gRPC (it reconnects them) and never replaced; a broker is "up" while it has
// a working PublishAsync stream. Publishes are routed over a hashring of the
// up brokers.
type brokers struct {
	opts         []grpc.DialOption
	ackReceived  ackReceivedFunc
	streamFailed func(b *broker, gen uint64) // a stream ended with acks in flight
	onChange     func()                      // a broker went up or down
	probeLatency bool                        // measure each broker's latency when it comes up

	mu        sync.Mutex // serializes set changes and ring rebuilds; never held while waiting on a broker
	all       map[string]*broker
	seeds     []string        // bootstrap addresses: always connected
	metaAddrs map[string]bool // addresses the latest metadata lists
	closed    bool
	state     atomic.Pointer[ringState]
	done      chan struct{} // closed by Close
}

func newBrokers(opts []grpc.DialOption, seeds []string, ackReceived ackReceivedFunc,
	streamFailed func(*broker, uint64), onChange func()) *brokers {

	b := &brokers{
		opts:         opts,
		seeds:        seeds,
		metaAddrs:    map[string]bool{},
		ackReceived:  ackReceived,
		streamFailed: streamFailed,
		onChange:     onChange,
		all:          make(map[string]*broker),
		done:         make(chan struct{}),
	}
	b.state.Store(&ringState{ring: hashring.New(nil), byAddr: map[string]*broker{}, changed: make(chan struct{})})
	return b
}

// Update makes the set of brokers match the addresses the metadata lists,
// plus the bootstrap addresses: connections to new addresses are created
// (connecting happens in the background), and brokers no longer listed are
// closed. Unreachable brokers don't make it fail.
func (b *brokers) Update(metadataAddrs []string) error {
	var removed []*broker
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClientClosed
	}
	b.metaAddrs = make(map[string]bool, len(metadataAddrs))
	for _, addr := range metadataAddrs {
		b.metaAddrs[addr] = true
	}
	addrs := append(append([]string{}, metadataAddrs...), b.seeds...)
	keep := make(map[string]bool, len(addrs))
	for _, addr := range addrs {
		if keep[addr] {
			continue
		}
		keep[addr] = true
		if _, ok := b.all[addr]; ok {
			continue
		}
		broker, err := newBroker(addr, b)
		if err != nil {
			b.mu.Unlock()
			return err
		}
		b.all[addr] = broker
	}
	for addr, broker := range b.all {
		if !keep[addr] {
			delete(b.all, addr)
			removed = append(removed, broker)
		}
	}
	b.rebuildLocked()
	b.mu.Unlock()

	// Close removed brokers without holding b.mu: their goroutines take it.
	for _, broker := range removed {
		broker.Close()
	}
	return nil
}

// Close closes every broker.
func (b *brokers) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	close(b.done)
	all := make([]*broker, 0, len(b.all))
	for _, broker := range b.all {
		all = append(all, broker)
	}
	b.all = map[string]*broker{}
	b.rebuildLocked()
	b.mu.Unlock()

	for _, broker := range all {
		broker.Close()
	}
}

// rebuild publishes a new view from the brokers' current states.
func (b *brokers) rebuild() {
	b.mu.Lock()
	b.rebuildLocked()
	b.mu.Unlock()
}

// rebuildLocked reads every broker's state now, so the last rebuild after any
// state change reflects it (a state change always triggers a rebuild after
// the change is visible). The ring holds the up brokers the metadata lists;
// bootstrap addresses the metadata doesn't list (aliases, load balancers)
// only when none of those is up. Must be called with b.mu held.
func (b *brokers) rebuildLocked() {
	state := &ringState{byAddr: make(map[string]*broker, len(b.all)), changed: make(chan struct{})}
	var listed, seedsOnly []*broker
	for addr, broker := range b.all {
		state.byAddr[addr] = broker
		if !broker.up.Load() {
			continue
		}
		state.live = append(state.live, broker)
		if b.metaAddrs[addr] {
			listed = append(listed, broker)
		} else {
			seedsOnly = append(seedsOnly, broker)
		}
	}
	state.up = listed
	if len(listed) == 0 {
		state.up = seedsOnly
	}
	weights := make(map[string]int, len(state.up))
	for _, broker := range state.up {
		weights[broker.addr] = ringPoints
	}
	sort.Slice(state.up, func(i, j int) bool { return state.up[i].addr < state.up[j].addr })
	sort.Slice(state.live, func(i, j int) bool { return state.live[i].addr < state.live[j].addr })
	state.ring = hashring.NewWithWeights(weights)
	old := b.state.Swap(state)
	close(old.changed)
}

// waitUp waits until a broker is up. It returns ErrNoBrokers if ctx ends
// first, and ErrClientClosed if the brokers are closed.
func (b *brokers) waitUp(ctx context.Context) error {
	for {
		state := b.state.Load()
		if len(state.live) > 0 {
			return nil
		}
		select {
		case <-state.changed:
		case <-b.done:
			return ErrClientClosed
		case <-ctx.Done():
			return ErrNoBrokers
		}
	}
}

// pick returns the up broker a publish to the stream partition goes to. A
// broker in exclude (the stream generation a send failed on) is skipped until
// it has a new stream. When no eligible broker is up, pick waits for one
// within ctx, or within wait if ctx has no deadline (then ErrNoBrokers).
func (b *brokers) pick(ctx context.Context, stream string, partition int32,
	exclude map[*broker]uint64, wait time.Duration) (*broker, error) {

	var timeout <-chan time.Time
	for {
		state := b.state.Load()
		if broker := state.pick(stream, partition, exclude); broker != nil {
			return broker, nil
		}
		if timeout == nil {
			if _, ok := ctx.Deadline(); !ok && wait > 0 {
				timer := time.NewTimer(wait)
				defer timer.Stop()
				timeout = timer.C
			}
		}
		select {
		case <-state.changed:
		case <-b.done:
			return nil, ErrClientClosed
		case <-ctx.Done():
			return nil, ErrNoBrokers
		case <-timeout:
			return nil, ErrNoBrokers
		}
	}
}

// pick returns the first eligible up broker in the ring order for the stream
// partition, or nil.
func (s *ringState) pick(stream string, partition int32, exclude map[*broker]uint64) *broker {
	if len(s.up) == 0 {
		return nil
	}
	key := brokerHashringKey(stream, partition)
	if len(exclude) == 0 {
		addr, ok := s.ring.GetNode(key)
		if !ok {
			return nil
		}
		return s.byAddr[addr]
	}
	addrs, ok := s.ring.GetNodes(key, len(s.up))
	if !ok {
		return nil
	}
	for _, addr := range addrs {
		broker := s.byAddr[addr]
		if gen, excluded := exclude[broker]; !excluded || broker.generation() != gen {
			return broker
		}
	}
	return nil
}

// isUp reports whether the broker at addr is up.
func (b *brokers) isUp(addr string) bool {
	broker, ok := b.state.Load().byAddr[addr]
	return ok && broker.up.Load()
}

// waitMeasured waits, within ctx, until an up broker's latency is measured, so
// the Latency selection criteria has something to compare right after
// Connect.
func (b *brokers) waitMeasured(ctx context.Context) {
	for {
		for _, broker := range b.state.Load().live {
			if broker.Status().LastKnownLatency != time.Duration(math.MaxInt64) {
				return
			}
		}
		if !sleepUntilDone(ctx, 10*time.Millisecond) {
			return
		}
	}
}

// measureLatencies measures the up brokers' latency again (Latency selection).
func (b *brokers) measureLatencies() {
	if !b.probeLatency {
		return
	}
	for _, broker := range b.state.Load().live {
		go broker.measureLatency()
	}
}

// FromAddr returns an API client to the broker at addr, if it's up.
func (b *brokers) FromAddr(addr string) (proto.APIClient, error) {
	broker, ok := b.state.Load().byAddr[addr]
	if !ok {
		return nil, fmt.Errorf("no broker found: %v", addr)
	}
	if !broker.up.Load() {
		return nil, fmt.Errorf("broker %s: %w", addr, errBrokerDown)
	}
	return broker.client, nil
}

// ChooseBroker returns an API client to an up broker, chosen by the criteria.
func (b *brokers) ChooseBroker(selectionCriteria SelectionCriteria) (proto.APIClient, error) {
	up := b.state.Load().live
	if len(up) == 0 {
		return nil, ErrNoBrokers
	}
	chosen := up[rand.Intn(len(up))]
	switch selectionCriteria {
	case Latency:
		for _, broker := range up {
			if broker.Status().LastKnownLatency < chosen.Status().LastKnownLatency {
				chosen = broker
			}
		}
	case Workload:
		for _, broker := range up {
			if broker.Status().PartitionCount < chosen.Status().PartitionCount {
				chosen = broker
			}
		}
	}
	return chosen.client, nil
}

// setPartitionCounts records each broker's partition count from metadata,
// for the Workload selection criteria.
func (b *brokers) setPartitionCounts(metadata *Metadata) {
	state := b.state.Load()
	for _, info := range metadata.Brokers() {
		if broker, ok := state.byAddr[info.Addr()]; ok {
			status := *broker.Status()
			status.PartitionCount = info.LeaderCount() + info.PartitionCount()
			broker.status.Store(&status)
		}
	}
}

// connectError returns why the brokers can't be reached (a refused
// connection, a TLS error), from a quick RPC on each, for Connect to report
// when none came up.
func (b *brokers) connectError() error {
	var lastErr error
	for _, broker := range b.state.Load().byAddr {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := broker.client.FetchMetadata(ctx, &proto.FetchMetadataRequest{Streams: []string{"\x00"}})
		cancel()
		if err != nil {
			lastErr = err
		}
	}
	return lastErr
}

func brokerHashringKey(stream string, partition int32) string {
	return fmt.Sprintf("%s:%d", stream, partition)
}

// broker is a connection to one broker and the PublishAsync stream on it.
type broker struct {
	addr    string
	conn    *grpc.ClientConn
	client  proto.APIClient
	brokers *brokers
	ctx     context.Context // ends with Close; the stream lives on it
	cancel  context.CancelFunc
	done    chan struct{} // closed when the owner goroutine exits
	up      atomic.Bool
	status  atomic.Pointer[brokerStatus]
	// dispatching is set while an ack is delivered to a handler, so a Close
	// called from the handler doesn't wait for its own goroutine.
	dispatching atomic.Bool

	sendSlot chan struct{} // serializes sends (gRPC streams allow one sender)
	mu       sync.Mutex
	stream   proto.API_PublishAsyncClient // nil while down
	gen      uint64                       // incremented for each new stream
}

func newBroker(addr string, parent *brokers) (*broker, error) {
	conn, err := grpc.NewClient("passthrough:///"+addr, parent.opts...)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &broker{
		addr:     addr,
		conn:     conn,
		client:   proto.NewAPIClient(conn),
		brokers:  parent,
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
		sendSlot: make(chan struct{}, 1),
	}
	// Latency is unknown until measured: rank the broker last until then.
	b.status.Store(&brokerStatus{LastKnownLatency: time.Duration(math.MaxInt64)})
	go b.run()
	return b, nil
}

// run owns the broker's PublishAsync stream: it opens one whenever the
// connection is ready, delivers its acks, and on failure marks the broker
// down and fails the publishes in flight on it.
func (b *broker) run() {
	defer close(b.done)
	quickFailures := 0
	for b.ctx.Err() == nil {
		state := b.conn.GetState()
		if state == connectivity.Shutdown {
			return
		}
		if state != connectivity.Ready {
			b.conn.Connect()
			if !b.conn.WaitForStateChange(b.ctx, state) {
				return
			}
			continue
		}
		started := time.Now()
		stream, err := b.client.PublishAsync(b.ctx)
		if err == nil {
			b.mu.Lock()
			b.gen++
			gen := b.gen
			b.stream = stream
			b.mu.Unlock()
			b.setUp(true)
			if b.brokers.probeLatency {
				go b.measureLatency()
			}

			for {
				resp, err := stream.Recv()
				if err != nil {
					break
				}
				b.dispatching.Store(true)
				b.brokers.ackReceived(resp)
				b.dispatching.Store(false)
			}

			b.mu.Lock()
			b.stream = nil
			b.mu.Unlock()
			// The stream's pending publishes won't be acked (also when the
			// broker was removed or closed).
			go b.brokers.streamFailed(b, gen)
			if b.ctx.Err() != nil {
				return
			}
			b.setUp(false)
		}
		// A stream that fails right away (the server rejects it, or the
		// connection is flapping) backs off before the next one.
		if time.Since(started) < time.Second {
			quickFailures++
			if !sleepUntilDone(b.ctx, resubscribeBackoff(quickFailures)) {
				return
			}
		} else {
			quickFailures = 0
		}
	}
}

func (b *broker) setUp(up bool) {
	if b.up.Swap(up) == up {
		return
	}
	b.brokers.rebuild()
	if b.brokers.onChange != nil {
		b.brokers.onChange()
	}
}

// measureLatency records how long a FetchMetadata takes on this broker, for
// the Latency selection criteria.
func (b *broker) measureLatency() {
	ctx, cancel := context.WithTimeout(b.ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	// Ask for one stream that can't exist (names can't contain NUL): an
	// empty list would return every stream.
	if _, err := b.client.FetchMetadata(ctx, &proto.FetchMetadataRequest{Streams: []string{"\x00"}}); err != nil {
		return
	}
	status := *b.Status()
	status.LastKnownLatency = time.Since(start)
	b.status.Store(&status)
}

func (b *broker) Status() *brokerStatus {
	return b.status.Load()
}

// generation returns the broker's current stream generation.
func (b *broker) generation() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.gen
}

// isCurrent reports whether gen is the broker's current, working stream.
func (b *broker) isCurrent(gen uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stream != nil && b.gen == gen
}

// send sends a publish request on the broker's stream and returns the
// generation of the stream used (on failure, the one that failed).
func (b *broker) send(ctx context.Context, req *proto.PublishRequest) (uint64, error) {
	select {
	case b.sendSlot <- struct{}{}:
	default:
		// Another send is in progress: wait for it, or for ctx.
		select {
		case b.sendSlot <- struct{}{}:
		case <-ctx.Done():
			return b.generation(), ctx.Err()
		}
	}
	defer func() { <-b.sendSlot }()

	b.mu.Lock()
	stream, gen := b.stream, b.gen
	b.mu.Unlock()
	if stream == nil {
		return gen, errBrokerDown
	}
	return gen, stream.Send(req)
}

// Close closes the connection and stops the owner goroutine.
func (b *broker) Close() {
	b.cancel()
	b.conn.Close()
	if b.dispatching.Load() {
		// Called from (or concurrently with) an ack handler: don't wait for
		// the owner goroutine, which may be the caller. It exits once the
		// handler returns.
		return
	}
	<-b.done
}

// sleepUntilDone sleeps for d, or until ctx is done (it then returns false).
func sleepUntilDone(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
