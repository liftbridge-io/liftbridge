package liftbridge

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	proto "github.com/liftbridge-io/liftbridge/client/v3/api"
)

// ConsumerError is an error that occurs asynchronously on a consumer.
type ConsumerError struct {
	wrappedErr error
}

// Error returns the error string.
func (c *ConsumerError) Error() string {
	return fmt.Sprintf("ConsumerError: %s", c.wrappedErr.Error())
}

func newConsumerError(err error) error {
	return &ConsumerError{wrappedErr: err}
}

const defaultAutoCheckpointInterval = 5 * time.Second

func defaultFetchAssignmentsInterval(timeout time.Duration) time.Duration {
	return time.Duration(0.4 * float64(timeout))
}

// AutoOffset determines behavior for where a consumer should start consuming a
// stream partition when the consumer group does not have a committed offset,
// e.g. because the group was just created.
type AutoOffset int

const (
	// autoOffsetNewOnly sets the default start position to the end of the
	// partition, i.e. only new messages will be received.
	autoOffsetNewOnly AutoOffset = iota

	// autoOffsetEarliest sets the default start position to the earliest
	// message received in the partition.
	autoOffsetEarliest

	// autoOffsetLatest sets the default start position to the last message
	// received in the partition.
	autoOffsetLatest

	// autoOffsetNone will cause an error to be sent on the Handler if no
	// previous offset is found for the consumer group.
	autoOffsetNone
)

// ConsumerOptions are used to configure new consumers.
type ConsumerOptions struct {
	// ConsumerID uniquely identifies a logical consumer. This ID should not be
	// reused across consumers. If a ConsumerID is not supplied, a random one
	// will be generated.
	ConsumerID string

	// AutoCheckpointInterval determines the frequency the consumer's positions
	// are committed to Liftbridge. A value of 0 disables auto checkpointing.
	// The default value is 5 seconds if not set.
	AutoCheckpointInterval time.Duration

	// AutoOffsetDefault determines the behavior for where a consumer should
	// start consuming a stream partition when the consumer group does not have
	// a committed offset, e.g. because the group was just created. If not set,
	// defaults to AutoOffsetNewOnly.
	AutoOffset AutoOffset

	// FetchAssignmentsInterval is a function which returns the frequency to
	// fetch partition assignments from the consumer group coordinator. This
	// also acts as a health check to keep the consumer active in the group.
	// Increasing this too much may cause the group coordinator to think the
	// consumer has failed and remove it from the group. The function argument
	// is the timeout duration configured on the server. If not set, this will
	// default to 0.4 * timeout.
	FetchAssignmentsInterval func(timeout time.Duration) time.Duration
}

// ConsumerOption is a function on the ConsumerOptions for a consumer. These
// are used to configure particular consumer options.
type ConsumerOption func(*ConsumerOptions) error

// AutoCheckpoint determines the frequency in which the consumer's positions
// should be committed to Liftbridge. A value of 0 disables auto checkpointing.
// Defaults to 5 seconds if not set.
func AutoCheckpoint(interval time.Duration) ConsumerOption {
	return func(o *ConsumerOptions) error {
		o.AutoCheckpointInterval = interval
		return nil
	}
}

// AutoOffsetEarliest sets the default start position to the earliest message
// received in the partition.
func AutoOffsetEarliest() ConsumerOption {
	return func(o *ConsumerOptions) error {
		o.AutoOffset = autoOffsetEarliest
		return nil
	}
}

// AutoOffsetLatest sets the default start position to the last message
// received in the partition.
func AutoOffsetLatest() ConsumerOption {
	return func(o *ConsumerOptions) error {
		o.AutoOffset = autoOffsetLatest
		return nil
	}
}

// AutoOffsetNone will cause an error to be sent on the Handler if no previous
// offset is found for the consumer group.
func AutoOffsetNone() ConsumerOption {
	return func(o *ConsumerOptions) error {
		o.AutoOffset = autoOffsetNone
		return nil
	}
}

// ConsumerID uniquely identifies a logical consumer. This ID should not be
// reused across consumers. If a ConsumerID is not supplied, a random one
// will be generated.
func ConsumerID(id string) ConsumerOption {
	return func(o *ConsumerOptions) error {
		if id == "" {
			return errors.New("invalid consumer id")
		}
		o.ConsumerID = id
		return nil
	}
}

// FetchAssignmentsInterval is a function which returns the frequency to fetch
// partition assignments from the consumer group coordinator. This also acts as
// a health check to keep the consumer active in the group. Increasing this too
// much may cause the group coordinator to think the consumer has failed and
// remove it from the group. The function argument is the timeout duration
// configured on the server. If not set, this will default to 0.4 * timeout.
func FetchAssignmentsInterval(f func(time.Duration) time.Duration) ConsumerOption {
	return func(o *ConsumerOptions) error {
		if f == nil {
			return errors.New("FetchAssignmentsInterval function cannot be nil")
		}
		o.FetchAssignmentsInterval = f
		return nil
	}
}

type subscription struct {
	epoch               uint64
	offset              int64
	lastCommittedOffset int64
	ctxCancel           context.CancelFunc
	// dead is set when the subscription's stream ended with an error: it
	// stays in the map so its progress is still committed, and the next
	// reconcile replaces it, starting after that progress. terminal is set
	// when it ended because the readonly partition was read to its end: it
	// isn't replaced while the group epoch stays the same.
	dead     atomic.Bool
	terminal atomic.Bool
}

func (s *subscription) cancel() {
	if s.ctxCancel != nil {
		s.ctxCancel()
	}
}

type streamSubscriptions map[int32]*subscription

// Consumer is a member of a consumer group. Consumer groups provide an API to
// better facilitate the consumption of Liftbridge streams. This encompasses
// several different but related goals:
// 1) Provide a mechanism for clients to track their position in a stream
// automatically, i.e. "durable" consumers.
// 2) Provide a mechanism for distributed, fault-tolerant stream consumption.
// 3) Provide a mechanism for coordinating and balancing stream consumption by
// managing partition assignments for consumers.
// 4) Provide a mechanism for consuming multiple streams in aggregate.
type Consumer struct {
	opts          *ConsumerOptions
	groupID       string
	client        *client
	closed        chan struct{}
	mu            sync.RWMutex
	subscriptions sync.Map // maps "<stream>-<partition>" to a subscription
	session       *consumerSession
}

// consumerTeardownTimeout bounds the final checkpoint and the leave of a
// session's teardown.
const consumerTeardownTimeout = 5 * time.Second

// consumerSession is one Subscribe call's lifetime: it ends when its context
// is cancelled or the consumer is closed, and is torn down once (final
// checkpoint, leave the group).
type consumerSession struct {
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup // the consumer's own loops (not handler calls)
	stopped atomic.Bool    // set first in teardown: no handler call is admitted after
	once    sync.Once
	done    chan struct{} // closed when the teardown is over
	err     error         // the teardown's LeaveConsumerGroup error
}

func (s *consumerSession) startGoroutine(f func()) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		f()
	}()
}

func (c *client) newConsumer(groupID string, options []ConsumerOption) (*Consumer, error) {
	if groupID == "" {
		return nil, errors.New("invalid consumer group id")
	}
	opts := &ConsumerOptions{
		AutoCheckpointInterval:   defaultAutoCheckpointInterval,
		FetchAssignmentsInterval: defaultFetchAssignmentsInterval,
	}
	for _, opt := range options {
		if err := opt(opts); err != nil {
			return nil, err
		}
	}
	if opts.ConsumerID == "" {
		opts.ConsumerID = newID()
	}

	cons := &Consumer{
		opts:    opts,
		groupID: groupID,
		client:  c,
		closed:  make(chan struct{}),
	}
	return cons, nil
}

// Subscribe begins consuming from assigned partitions. If no partitions are
// assigned to this consumer, this will wait for partitions to be assigned.
// Cancelling ctx ends the subscription like Close (final checkpoint, leave the
// group), after which Subscribe may be called again; it waits, within its ctx,
// for the previous subscription to finish ending.
func (c *Consumer) Subscribe(ctx context.Context, streams []string, handler Handler) error {
	c.mu.Lock()
	// Wait for a teardown in progress (a cancelled previous Subscribe)
	// without holding c.mu: the teardown's handlers may call into the
	// consumer.
	for c.session != nil && c.session.ctx.Err() != nil {
		prev := c.session
		c.mu.Unlock()
		// Its watcher is tearing it down.
		select {
		case <-prev.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		c.mu.Lock()
		if c.session == prev {
			c.session = nil
		}
	}
	defer c.mu.Unlock()
	select {
	case <-c.closed:
		return errors.New("consumer is closed")
	default:
	}
	if c.session != nil {
		return errors.New("subscribe has already been called " +
			"- cancel previous Context before calling Subscribe again")
	}

	joinReq := &proto.JoinConsumerGroupRequest{
		GroupId:    c.groupID,
		ConsumerId: c.opts.ConsumerID,
		Streams:    streams,
	}
	var resp *proto.JoinConsumerGroupResponse
	err := c.client.doResilientRPC(ctx, func(client proto.APIClient) error {
		r, err := client.JoinConsumerGroup(ctx, joinReq)
		if err != nil {
			return err
		}
		resp = r
		return nil
	})
	if err != nil {
		return err
	}

	var (
		interval = c.opts.FetchAssignmentsInterval(
			time.Duration(resp.ConsumerTimeout))
		coordinatorTimeout = time.Duration(resp.CoordinatorTimeout)
	)
	sess := &consumerSession{done: make(chan struct{})}
	sess.ctx, sess.cancel = context.WithCancel(ctx)
	c.session = sess

	sess.startGoroutine(func() {
		c.consumerLoop(sess, resp.Coordinator, interval, coordinatorTimeout,
			resp.Epoch, handler)
	})
	if c.opts.AutoCheckpointInterval > 0 {
		sess.startGoroutine(func() { c.checkpointLoop(sess) })
	}
	// Cancelling the Subscribe context ends the session like Close.
	go func() {
		<-sess.ctx.Done()
		sess.teardown(c)
	}()
	return nil
}

// teardown ends the session once: it stops admitting handler calls, stops the
// consumer's loops and subscriptions, commits the offsets (with automatic
// checkpointing), and leaves the group. A handler call admitted just before
// may still be running, and an offset it records afterwards is delivered
// again to the group.
func (s *consumerSession) teardown(c *Consumer) {
	s.once.Do(func() {
		s.stopped.Store(true)
		s.cancel()
		s.wg.Wait()
		if c.opts.AutoCheckpointInterval > 0 {
			ctx, cancel := context.WithTimeout(context.Background(), consumerTeardownTimeout)
			_ = c.checkpoint(ctx)
			cancel()
		}
		s.err = c.leave()
		c.resetSubscriptions()
		close(s.done)
	})
}

// teardownWait runs the session's teardown, or waits for the one running.
func (s *consumerSession) teardownWait(c *Consumer) {
	s.teardown(c)
	<-s.done
}

// leave removes the consumer from the group.
func (c *Consumer) leave() error {
	ctx, cancel := context.WithTimeout(context.Background(), consumerTeardownTimeout)
	defer cancel()
	return c.client.doResilientRPC(ctx, func(client proto.APIClient) error {
		_, err := client.LeaveConsumerGroup(ctx,
			&proto.LeaveConsumerGroupRequest{
				GroupId:    c.groupID,
				ConsumerId: c.opts.ConsumerID,
			},
		)
		return err
	})
}

type cursor struct {
	sub    *subscription
	offset int64
}

// Checkpoint commits the consumer's current offset positions for the stream
// partitions it is subscribed to. The offsets that are committed will be used
// after each group rebalance or on consumer startup to allow consumers to pick
// up where they left off. This is intended to be used if auto checkpointing is
// disabled and the consumer needs more fine-grained control over when offsets
// are committed, e.g. to avoid redelivery of processed messages.
func (c *Consumer) Checkpoint(ctx context.Context) error {
	c.mu.RLock()
	if c.session == nil || c.session.ctx.Err() != nil {
		c.mu.RUnlock()
		return errors.New("consumer is not currently subscribed to any streams")
	}
	c.mu.RUnlock()

	return c.checkpoint(ctx)
}

func (c *Consumer) checkpoint(ctx context.Context) error {
	cursors := make(map[string]map[int32]cursor)
	c.subscriptions.Range(func(key, value interface{}) bool {
		var (
			stream, partition = parseSubscriptionKey(key.(string))
			subscription      = value.(*subscription)
			offset            = atomic.LoadInt64(&subscription.offset)
		)
		if offset == -1 {
			return true
		}
		lastCommittedOffset := atomic.LoadInt64(&subscription.lastCommittedOffset)
		if lastCommittedOffset == offset {
			return true
		}
		streamCursors, ok := cursors[stream]
		if !ok {
			streamCursors = make(map[int32]cursor)
			cursors[stream] = streamCursors
		}
		streamCursors[partition] = cursor{sub: subscription, offset: offset}
		return true
	})

	for stream, partitions := range cursors {
		for partition, cursor := range partitions {
			if err := c.client.SetCursor(ctx, c.cursorID(), stream, partition, cursor.offset); err != nil {
				return err
			}
			atomic.StoreInt64(&cursor.sub.lastCommittedOffset, cursor.offset)
		}
	}
	return nil
}

// Close the consumer and remove it from the consumer group. It may be called
// from a handler. After Close starts, no handler call is admitted; a call
// admitted just before may still be running when it returns. The consumer is
// closed even if leaving the group fails (the error is returned).
func (c *Consumer) Close() error {
	c.mu.Lock()
	sess := c.session
	select {
	case <-c.closed:
		// Already closing: wait for the first Close to finish.
		c.mu.Unlock()
		if sess != nil {
			sess.teardownWait(c)
		}
		return nil
	default:
	}
	close(c.closed)
	c.mu.Unlock()

	if sess == nil {
		return c.leave()
	}
	sess.teardownWait(c)
	if sess.err != nil {
		// Leaving failed (possibly at an earlier cancel): try again.
		return c.leave()
	}
	return nil
}

func (c *Consumer) checkpointLoop(sess *consumerSession) {
	for {
		select {
		case <-sess.ctx.Done():
			// The teardown makes the final checkpoint.
			return
		case <-time.After(c.opts.AutoCheckpointInterval):
		}
		// I'm not sure if there's much we can do with the error?
		_ = c.checkpoint(sess.ctx)
	}
}

func (c *Consumer) consumerLoop(sess *consumerSession, coordinator string,
	interval, timeout time.Duration, epoch uint64, handler Handler) {

	ctx := sess.ctx
	// stopped reports whether the loop must end: the consumer is closing or
	// the Subscribe context was canceled (every RPC fails at once then, so
	// the loop must not retry). Subscriptions are kept for the final
	// checkpoint; the session's teardown resets them.
	stopped := func() bool {
		select {
		case <-c.closed:
			return true
		default:
		}
		return ctx.Err() != nil
	}

	lastContact := time.Now()
	for {
		if stopped() {
			return
		}
		client, err := c.getAPIClientForCoordinator(ctx, coordinator)
		if err != nil {
			coordinator, epoch = c.checkCoordinator(ctx, lastContact, timeout,
				coordinator, epoch)
			sleepContext(ctx, 2*time.Second)
			continue
		}
		resp, err := client.FetchConsumerGroupAssignments(ctx,
			&proto.FetchConsumerGroupAssignmentsRequest{
				GroupId:    c.groupID,
				ConsumerId: c.opts.ConsumerID,
				Epoch:      epoch,
			},
		)
		if err != nil {
			coordinator, epoch = c.checkCoordinator(ctx, lastContact, timeout,
				coordinator, epoch)
			sleepContext(ctx, 2*time.Second)
			continue
		}
		lastContact = time.Now()

		c.reconcileSubscriptions(sess, resp.Assignments, resp.Epoch, handler)

		select {
		case <-c.closed:
		case <-ctx.Done():
		case <-time.After(interval):
		}
	}
}

func (c *Consumer) checkCoordinator(ctx context.Context, lastContact time.Time,
	timeout time.Duration, coordinator string, epoch uint64) (string, uint64) {

	// Check if coordinator has changed.
	newCoordinator, newEpoch, err := c.getUpdatedCoordinator(ctx)
	if err == nil && (newCoordinator != coordinator || newEpoch != epoch) {
		// Coordinator/epoch has changed.
		return newCoordinator, newEpoch
	}

	if t := time.Since(lastContact); t > timeout {
		// If the consumer has not reached the coordinator in the coordinator
		// timeout, report the coordinator as failed.
		_ = c.client.doResilientRPC(ctx, func(client proto.APIClient) error {
			_, err := client.ReportConsumerGroupCoordinator(ctx,
				&proto.ReportConsumerGroupCoordinatorRequest{
					GroupId:     c.groupID,
					ConsumerId:  c.opts.ConsumerID,
					Coordinator: coordinator,
					Epoch:       epoch,
				},
			)
			return err
		})
	}

	return coordinator, epoch
}

func (c *Consumer) getUpdatedCoordinator(ctx context.Context) (string, uint64, error) {
	metadata, err := c.client.FetchMetadata(ctx, ConsumerGroups([]string{c.groupID}))
	if err != nil {
		return "", 0, err
	}
	groupInfo := metadata.GetConsumerGroup(c.groupID)
	if groupInfo == nil {
		return "", 0, errors.New("no group metadata")
	}
	return groupInfo.Coordinator(), groupInfo.Epoch(), nil
}

func (c *Consumer) getAPIClientForCoordinator(ctx context.Context, coordinator string) (
	proto.APIClient, error) {

	var (
		client proto.APIClient
		err    error
	)
	for i := 0; i < 5; i++ {
		client, err = c.client.getAPIClientForBroker(coordinator)
		if err != nil {
			sleepContext(ctx, 50*time.Millisecond)
			c.client.updateMetadata(ctx)
			continue
		}
		break
	}
	return client, err
}

func (c *Consumer) reconcileSubscriptions(sess *consumerSession,
	assignments []*proto.PartitionAssignment, epoch uint64, handler Handler) {

	assignmentsMap := make(map[string]map[int32]struct{}, len(assignments))
	for _, assignment := range assignments {
		m := make(map[int32]struct{}, len(assignment.Partitions))
		for _, partition := range assignment.Partitions {
			m[partition] = struct{}{}
		}
		assignmentsMap[assignment.Stream] = m
	}

	// Cancel all subscriptions that we no longer have assignments for.
	c.subscriptions.Range(func(key, value interface{}) bool {
		var (
			stream, partition = parseSubscriptionKey(key.(string))
			subscription      = value.(*subscription)
		)
		streamAssignments, ok := assignmentsMap[stream]
		if !ok {
			subscription.cancel()
			c.subscriptions.Delete(key)
		} else if _, ok := streamAssignments[partition]; !ok {
			subscription.cancel()
			c.subscriptions.Delete(key)
		} else if subscription.epoch != epoch {
			// Still assigned, but the epoch changed: the consumer may have
			// lost the assignment and been reassigned since the previous
			// reconcile, and the server may have closed the subscription.
			// Replace it below, carrying its progress over.
			subscription.cancel()
			subscription.dead.Store(true)
		}
		return true
	})

	// Ensure we have subscriptions for partitions we do have assignments for.
	for stream, assignments := range assignmentsMap {
		for partition := range assignments {
			// Keep a live subscription, and one that read its readonly
			// partition to the end in this epoch.
			key := subscriptionKey(stream, partition)
			sub := &subscription{
				epoch:               epoch,
				offset:              -1,
				lastCommittedOffset: -1,
			}
			if v, ok := c.subscriptions.Load(key); ok {
				prev := v.(*subscription)
				if !prev.dead.Load() || (prev.terminal.Load() && prev.epoch == epoch) {
					continue
				}
				// Replace a dead one, carrying over its progress: the new
				// subscription starts after it, and commits it if it wasn't.
				sub.offset = atomic.LoadInt64(&prev.offset)
				sub.lastCommittedOffset = atomic.LoadInt64(&prev.lastCommittedOffset)
			}
			// The subscription is stored before its stream starts, so no
			// message's offset is missed.
			c.subscriptions.Store(key, sub)
			if err := c.subscribeToPartition(sess, stream, partition, sub, handler); err != nil {
				// Kept, marked dead: its progress is still committed, and the
				// next reconcile tries again (unless the readonly partition
				// was already read to its end).
				if errors.Is(err, ErrReadonlyPartition) {
					sub.terminal.Store(true)
				}
				sub.dead.Store(true)
				// Not tracked by the session: a handler may call Close,
				// which waits for the session's goroutines.
				go func() {
					if !sess.stopped.Load() {
						handler(nil, newConsumerError(err))
					}
				}()
			}
		}
	}
}

// subscribeToPartition subscribes sub to the stream partition, starting after
// the group's cursor or after sub's offset (carried over from the subscription
// it replaces), whichever is later. Its messages record their offsets on sub
// itself (not through the map), so a stream that was replaced can't move its
// replacement's offset. A subscription that ends with an error is marked dead
// (see subscription).
func (c *Consumer) subscribeToPartition(sess *consumerSession, stream string, partition int32,
	sub *subscription, handler Handler) error {

	startPosition, err := c.getStartPosition(sess.ctx, stream, partition,
		atomic.LoadInt64(&sub.offset))
	if err != nil {
		return err
	}

	subCtx, cancel := context.WithCancel(sess.ctx)
	sub.ctxCancel = cancel
	wrapped := func(msg *Message, err error) {
		if err != nil {
			if errors.Is(err, ErrReadonlyPartition) {
				sub.terminal.Store(true)
			}
			sub.dead.Store(true)
			sub.cancel()
		}
		if sess.stopped.Load() {
			return
		}
		handler(msg, err)
		if msg != nil {
			atomic.StoreInt64(&sub.offset, msg.Offset())
		}
	}
	if err := c.client.Subscribe(subCtx, stream, wrapped, Partition(partition),
		startPosition, consumer(c.groupID, c.opts.ConsumerID, sub.epoch)); err != nil {
		cancel()
		return err
	}
	return nil
}

func (c *Consumer) getStartPosition(ctx context.Context, stream string, partition int32,
	consumed int64) (SubscriptionOption, error) {

	cursor, err := c.client.FetchCursor(ctx, c.cursorID(), stream, partition)
	if err != nil {
		return nil, err
	}
	if consumed > cursor {
		// Consumed further than committed (by the subscription this one
		// replaces): continue after that.
		cursor = consumed
	}
	var startPosition SubscriptionOption
	if cursor == -1 {
		// Cursor doesn't exist. Use auto offset behavior.
		switch c.opts.AutoOffset {
		case autoOffsetNewOnly:
			startPosition = StartAtNewOnly()
		case autoOffsetEarliest:
			startPosition = StartAtEarliestReceived()
		case autoOffsetLatest:
			startPosition = StartAtLatestReceived()
		case autoOffsetNone:
			fallthrough
		default:
			return nil, fmt.Errorf("no previous consumer group offset found for partition %d of stream %s", partition, stream)
		}
	} else {
		startPosition = StartAtOffset(cursor + 1)
	}
	return startPosition, nil
}

func (c *Consumer) resetSubscriptions() {
	c.subscriptions.Range(func(key interface{}, value interface{}) bool {
		c.subscriptions.Delete(key)
		return true
	})
}

func (c *Consumer) cursorID() string {
	return fmt.Sprintf("__group:%s", c.groupID)
}

func subscriptionKey(stream string, partition int32) string {
	return fmt.Sprintf("%s-%d", stream, partition)
}

func parseSubscriptionKey(key string) (string, int32) {
	idx := strings.LastIndex(key, "-")
	if idx == -1 {
		panic(fmt.Sprintf("invalid subscription key %s", key))
	}
	var (
		stream         = key[:idx]
		partition, err = strconv.ParseInt(key[idx+1:], 10, 32)
	)
	if err != nil {
		panic(fmt.Sprintf("invalid subscription key %s", key))
	}
	return stream, int32(partition)
}
