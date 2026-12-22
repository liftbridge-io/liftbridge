package server

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Workiva/go-datastructures/queue"
	client "github.com/liftbridge-io/liftbridge/client/v3/api"
	"github.com/nats-io/nats.go"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/liftbridge-io/liftbridge/server/commitlog"
	encryption "github.com/liftbridge-io/liftbridge/server/encryption"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// recvChannelSize specifies the size of the channel that feeds the leader
// message processing loop.
const recvChannelSize = 64 * 1024

// legacyFollowerMarker is a file earlier versions left in a partition
// directory while a follower hadn't truncated against its leader. Epoch-aware
// truncation made it unnecessary; it's removed when found.
const legacyFollowerMarker = "follower-untruncated"

// testOnBecomeLeader, if set, is called when a partition starts leading (for
// unit tests).
var testOnBecomeLeader testHook[func(*partition)]

// lostDataMarker is a file in a partition directory marking that this server
// was the partition's only in-sync replica and lost its data (see
// partition.lostData).
const lostDataMarker = "lost-data"

const (
	// replicaRetryMinBackoff and replicaRetryMaxBackoff bound the backoff a
	// follower uses when a request to the partition leader fails.
	replicaRetryMinBackoff = 50 * time.Millisecond
	replicaRetryMaxBackoff = time.Second
)

var (
	// errMalformedLeaderOffsetResponse is returned when a leader epoch offset
	// response can't be decoded.
	errMalformedLeaderOffsetResponse = errors.New("malformed leader epoch offset response")
)

// timestamp returns the current time in Unix nanoseconds. This function exists
// for mocking purposes.
var timestamp = func() int64 { return time.Now().UnixNano() }

// subscription tracks state for a partition subscription.
type subscription struct {
	mu     sync.Mutex
	closed chan struct{}
	msgs   chan *client.Message
	errors chan *status.Status
}

func (s *subscription) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.closed:
		return
	default:
	}
	close(s.closed)
}

func (s *subscription) Messages() <-chan *client.Message {
	return s.msgs
}

func (s *subscription) Errors() <-chan *status.Status {
	return s.errors
}

func (s *subscription) Closed() <-chan struct{} {
	return s.closed
}

// replica tracks the latest log offset for a particular partition replica.
type replica struct {
	mu     sync.RWMutex
	offset int64
}

// updateLatestOffset sets the replica's latest log offset if the given offset
// is greater than the current offset. It returns a bool indicating if the
// offset was updated or not.
func (r *replica) updateLatestOffset(offset int64) (updated bool) {
	r.mu.Lock()
	if offset > r.offset {
		r.offset = offset
		updated = true
	}
	r.mu.Unlock()
	return
}

// getLatestOffset returns the replica's latest log offset.
func (r *replica) getLatestOffset() int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.offset
}

// snapshotProto returns a copy of the partition's metadata for a Raft
// snapshot.
func (p *partition) snapshotProto() *proto.Partition {
	p.mu.RLock()
	defer p.mu.RUnlock()
	cp := *p.Partition
	cp.Replicas = append([]string(nil), p.Partition.Replicas...)
	cp.Isr = append([]string(nil), p.Partition.Isr...)
	return &cp
}

// setLatestOffset sets the replica's latest log offset.
func (r *replica) setLatestOffset(offset int64) {
	r.mu.Lock()
	r.offset = offset
	r.mu.Unlock()
}

// EventTimestamps contains the first and latest times when an event has
// occurred.
type EventTimestamps struct {
	firstTime  time.Time // Time when the first event occurred.
	latestTime time.Time // Time when the latest event occurred.
}

// update should be called when an event has occurred. It updates the first and
// latest timestamps.
func (e *EventTimestamps) update() {
	timestamp := time.Now()
	if e.firstTime.IsZero() {
		e.firstTime = timestamp
	}
	e.latestTime = timestamp
}

// groupMember tracks state for a consumer group member.
type groupMember struct {
	consumerID string
	groupEpoch uint64
	sub        *subscription
}

// partition represents a replicated message stream partition backed by a
// durable commit log. A partition is attached to a NATS subject and stores
// messages on that subject in a file-backed log. A partition has a set of
// replicas assigned to it, which are the brokers responsible for replicating
// the partition. The ISR, or in-sync replicas set, is the set of replicas
// which are currently caught up with the partition leader's log. If a replica
// falls behind, it will be removed from the ISR. Followers replicate the
// leader's log by fetching messages from it. All partition access should go
// through exported methods.
type partition struct {
	mu               sync.RWMutex
	closeMu          sync.Mutex
	sub              *nats.Subscription // Subscription to partition NATS subject
	leaderReplSub    *nats.Subscription // Subscription for replication requests from followers
	leaderOffsetSub  *nats.Subscription // Subscription for leader epoch offset requests from followers
	log              commitlog.CommitLog
	srv              *Server
	lastDropWarn     atomic.Int64 // UnixNano of the last dropped-message warning
	isLeading        bool
	isFollowing      bool
	isClosed         bool
	followerShutdown sync.WaitGroup // Tracks the follower replication loop so stopFollowing can wait for it
	closing          bool           // Set when close() begins; any path that starts a leader/follower term must check it after stopLeadingOrFollowing (which may release mu)
	replicas         map[string]struct{}
	isr              map[string]*replica
	minISR           int
	replicators      map[string]*replicator
	recvChan         chan *nats.Msg            // Publishes received in the current leader term, waiting to be appended
	pendingISR       map[string]*pendingExpand // Replicas this leader asked to add to the ISR, not yet added here
	fencingEpoch     uint64                    // Leader epoch being fenced before this server leads (see mustFence)
	termStartOffset  int64                     // Log end when this server started leading (see TermCommitted)
	dir              string                    // Data directory
	// lostData is set if this server was the partition's only in-sync
	// replica and rejoined the cluster without its data (lostDataMarker in
	// its directory): it never leads the partition, which stays offline
	// until an operator accepts the loss by removing the marker.
	lostData                      bool
	commitQueue                   *queue.Queue
	commitCheck                   chan struct{}
	recovered                     bool
	stopFollower                  chan struct{}
	stopLeader                    chan struct{}
	notify                        chan struct{}
	belowMinISR                   bool
	pause                         bool // Pause replication on the leader (for unit testing)
	shutdown                      sync.WaitGroup
	paused                        bool
	autoPauseTime                 time.Duration
	autoPauseDisableIfSubscribers bool
	subscriberCount               int64
	messagesReceivedTimestamps    EventTimestamps // First and latest time a message was received on this partition
	pauseTimestamps               EventTimestamps // First and latest time this partition was paused or resumed
	readonlyTimestamps            EventTimestamps // First and latest time this partition had its read-only status changed
	encryptionHandler             encryption.Codec
	consumersMu                   sync.Mutex
	consumers                     map[string]*groupMember // Maps consumer groups to consumers
	// leaderChangedAt (unix nanos) is when this server last learned of a new
	// leader for the partition; interestWaitFailed is 1+ the leader epoch in
	// which a publish waited for the leader's subscription in vain (see
	// apiServer.waitForLeaderInterest).
	leaderChangedAt    atomic.Int64
	interestWaitFailed atomic.Uint64
	*proto.Partition
}

// newPartition creates a new stream partition. If the partition is recovered,
// it should not be started until the recovery process has completed to avoid
// starting it in an intermediate state. This call will initialize or recover
// the partition's backing commit log or return an error if it fails to do so.
//
// A partitioned stream maps to separate NATS subjects: subject, subject.1,
// subject.2, etc.
func (s *Server) newPartition(protoPartition *proto.Partition, recovered bool, config *proto.StreamConfig) (*partition, error) {
	streamsConfig := &StreamsConfig{
		SegmentMaxBytes:               s.config.Streams.SegmentMaxBytes,
		SegmentMaxAge:                 s.config.Streams.SegmentMaxAge,
		RetentionMaxBytes:             s.config.Streams.RetentionMaxBytes,
		RetentionMaxMessages:          s.config.Streams.RetentionMaxMessages,
		RetentionMaxAge:               s.config.Streams.RetentionMaxAge,
		CleanerInterval:               s.config.Streams.CleanerInterval,
		Compact:                       s.config.Streams.Compact,
		CompactMaxGoroutines:          s.config.Streams.CompactMaxGoroutines,
		AutoPauseTime:                 s.config.Streams.AutoPauseTime,
		AutoPauseDisableIfSubscribers: s.config.Streams.AutoPauseDisableIfSubscribers,
		MinISR:                        s.config.Clustering.MinISR,
		Encryption:                    s.config.Streams.Encryption,
		ConcurrencyControl:            s.config.Streams.ConcurrencyControl,
	}
	streamsConfig.ApplyOverrides(config)
	// Internal streams publish without an expected offset, so concurrency
	// control would reject every publish after the first.
	if isReservedStream(protoPartition.Stream) {
		streamsConfig.ConcurrencyControl = false
	}
	var (
		file = filepath.Join(s.config.DataDir, "streams", protoPartition.Stream,
			strconv.FormatInt(int64(protoPartition.Id), 10))
		name = fmt.Sprintf("[stream=%s, partition=%d]", protoPartition.Stream, protoPartition.Id)

		log, err = commitlog.New(commitlog.Options{
			Name:                 name,
			Path:                 file,
			MaxSegmentBytes:      streamsConfig.SegmentMaxBytes,
			MaxSegmentAge:        streamsConfig.SegmentMaxAge,
			MaxLogBytes:          streamsConfig.RetentionMaxBytes,
			MaxLogMessages:       streamsConfig.RetentionMaxMessages,
			MaxLogAge:            streamsConfig.RetentionMaxAge,
			CleanerInterval:      streamsConfig.CleanerInterval,
			FlushInterval:        s.config.Streams.FlushInterval,
			Compact:              streamsConfig.Compact,
			CompactMaxGoroutines: streamsConfig.CompactMaxGoroutines,
			Logger:               s.logger,
			ConcurrencyControl:   streamsConfig.ConcurrencyControl,
		})
	)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create commit log")
	}

	replicas := make(map[string]struct{}, len(protoPartition.Replicas))
	for _, replica := range protoPartition.Replicas {
		replicas[replica] = struct{}{}
	}

	isr := make(map[string]*replica, len(protoPartition.Isr))
	for _, rep := range protoPartition.Isr {
		offset := int64(-1)
		// For this server, initialize the replica offset to the newest offset.
		if rep == s.config.Clustering.ServerID {
			offset = log.NewestOffset()
		}
		isr[rep] = &replica{offset: offset}
	}

	st := &partition{
		Partition:                     protoPartition,
		log:                           log,
		srv:                           s,
		replicas:                      replicas,
		isr:                           isr,
		minISR:                        streamsConfig.MinISR,
		commitCheck:                   make(chan struct{}, len(protoPartition.Replicas)),
		notify:                        make(chan struct{}, 1),
		recovered:                     recovered,
		autoPauseTime:                 streamsConfig.AutoPauseTime,
		autoPauseDisableIfSubscribers: streamsConfig.AutoPauseDisableIfSubscribers,
		consumers:                     make(map[string]*groupMember),
	}
	st.leaderChangedAt.Store(time.Now().UnixNano())

	if streamsConfig.Encryption {
		// Init handler for Encryption-at-Rest

		encryptionHandler, err := encryption.NewLocalEncryptionHandler()

		if err != nil {
			return nil, errors.Wrap(err, "Failed to initialize encryption handler on partition")
		}

		st.encryptionHandler = encryptionHandler
	}

	st.dir = file
	if _, err := os.Stat(filepath.Join(file, lostDataMarker)); err == nil {
		st.lostData = true
	} else if !os.IsNotExist(err) {
		return nil, errors.Wrap(err, "failed to check lost data marker")
	}

	// Remove a marker left by an earlier version. Its follower reconciles with
	// the leader through epochs like any other.
	if err := os.Remove(filepath.Join(file, legacyFollowerMarker)); err != nil && !os.IsNotExist(err) {
		return nil, errors.Wrap(err, "failed to remove legacy follower marker")
	}

	return st, nil
}

// replacePartition creates a new stream partition to replace another one. The
// old partition's events timestamps are kept.
func (s *Server) replacePartition(oldPartition *partition, recovered bool, config *proto.StreamConfig) (*partition, error) {
	st, err := s.newPartition(oldPartition.Partition, recovered, config)

	if err == nil {
		st.messagesReceivedTimestamps = oldPartition.MessagesReceivedTimestamps()
		st.pauseTimestamps = oldPartition.PauseTimestamps()
		st.readonlyTimestamps = oldPartition.ReadonlyTimestamps()
	}

	return st, err
}

// String returns a human-readable string representation of the partition.
func (p *partition) String() string {
	return fmt.Sprintf("[stream=%s, partition=%d]", p.Stream, p.Id)
}

// close stops the partition if it is running and closes the commit log. Must
// be called within the scope of the partition mutex.
func (p *partition) close() error {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()

	if p.isClosed {
		return nil
	}

	// Mark the partition as closing before stopping it. Stopping a leader
	// releases the partition mutex while it waits for the leader goroutines,
	// so a leader change applied by the Raft FSM can run in that window. It
	// must not start a new leader or follower term (e.g. truncating the log
	// we are about to close, or have just closed).
	p.closing = true

	// Stop leading or following before closing the log, so the leader and
	// follower goroutines (which stopLeadingOrFollowing waits for) never write
	// to a closed log. A follower appending replicated data to a closed log
	// panics. Close the log even if stopping failed (e.g. a NATS unsubscribe
	// error during shutdown): an open log keeps its background checkpointing
	// running after the partition is gone. We can't wait for the goroutines
	// then, since a failed stopLeading never signalled them to stop.
	stopErr := p.stopLeadingOrFollowing()
	if stopErr == nil {
		p.waitForTermGoroutines()
	}

	if err := p.log.Close(); err != nil {
		return err
	}
	if stopErr != nil {
		return stopErr
	}

	p.isClosed = true
	return nil
}

// waitForTermGoroutines waits for the leader and follower goroutines of any
// term to exit, releasing the partition mutex while waiting since they acquire
// it. stopLeadingOrFollowing only waits for the term it stops itself; if
// another caller (e.g. a leader change applied by the Raft FSM) is already
// stopping the term, it finds nothing to stop and returns while that term's
// goroutines are still running. Must be called with the mutex held and
// p.closing set, so no new term starts meanwhile.
func (p *partition) waitForTermGoroutines() {
	p.mu.Unlock()
	p.shutdown.Wait()
	p.followerShutdown.Wait()
	p.mu.Lock()
}

// Close stops the partition if it is running and closes the commit log.
func (p *partition) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.close()
}

// Pause stops the partition if it is running, closes the commit log and sets
// the paused flag.
func (p *partition) Pause() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.paused = true
	p.Paused = true // Also set the protobuf value (used for snapshotting)
	p.pauseTimestamps.update()

	return p.close()
}

// IsPaused indicates if the partition is currently paused.
func (p *partition) IsPaused() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.paused
}

// SetReadonly enables or disables readonly for the partition. When enabled,
// new messages cannot be written to the log and consumers will not block once
// they reach the end of the log. This does not affect replication.
func (p *partition) SetReadonly(readonly bool) {
	p.log.SetReadonly(readonly)

	p.mu.Lock()
	defer p.mu.Unlock()

	p.Readonly = readonly // Also set the protobuf value (used for snapshotting)
	p.readonlyTimestamps.update()
}

// IsReadonly indicates if the partition is currently readonly.
func (p *partition) IsReadonly() bool {
	return p.log.IsReadonly()
}

// GetGroupConsumer returns the consumer for the given group or nil if no
// consumer is subscribed.
func (p *partition) GetGroupConsumer(groupID string) *groupMember {
	p.consumersMu.Lock()
	defer p.consumersMu.Unlock()

	return p.consumers[groupID]
}

// Delete stops the partition if it is running, closes, and deletes the commit
// log.
func (p *partition) Delete() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	// As in close: no new term may start, and stop leading or following before
	// deleting the log so the partition goroutines never write to it once it's
	// closed. Delete the log even if stopping failed (without waiting, see
	// close).
	p.closing = true
	stopErr := p.stopLeadingOrFollowing()
	if stopErr == nil {
		p.waitForTermGoroutines()
	}

	if err := p.log.Delete(); err != nil {
		return err
	}
	return stopErr
}

// Subscribe sets up a subscription on the partition and begins sending
// messages on the returned channel. The subscription will run until the cancel
// channel is closed, the context is canceled, or an error is returned
// asynchronously on the status channel. If the subscriber is part of a
// consumer group, this will ensure only one member of the group is subscribed
// to the partition at a time.
func (p *partition) Subscribe(ctx context.Context, req *client.SubscribeRequest) (
	*subscription, *status.Status) {

	var (
		previousSubscriber *groupMember
		groupID            string
		consumerID         string
		groupEpoch         uint64
	)

	if req.Consumer != nil {
		groupID = req.Consumer.GroupId
		consumerID = req.Consumer.ConsumerId
		groupEpoch = req.Consumer.GroupEpoch
	}

	if groupID != "" {
		// Grab the consumers mutex if this subscriber is part of a consumer
		// group.
		p.consumersMu.Lock()
		defer p.consumersMu.Unlock()

		// If there is an existing member of the group subscribed to the
		// partition, check if the new subscriber has a more recent group
		// epoch. If it does, it will replace the existing consumer.
		existing, ok := p.consumers[groupID]
		if ok {
			if existing.groupEpoch > groupEpoch {
				return nil, status.New(codes.FailedPrecondition,
					"Consumer is not currently assigned this partition")
			}
			previousSubscriber = existing
		}
	}

	startOffset, st := p.getStartOffset(req)
	if st != nil {
		return nil, st
	}

	stopOffset, st := p.getStopOffset(req)
	if st != nil {
		return nil, st
	}

	if stopOffset != waitForNewMessages && stopOffset < startOffset {
		if req.StopPosition == client.StopPosition_STOP_ON_CANCEL {
			// Only a readonly partition has a stop offset here: starting
			// past its end means it was read to the end.
			return nil, status.New(codes.ResourceExhausted, "End of readonly partition")
		}
		return nil, status.New(
			codes.InvalidArgument, fmt.Sprintf("Stop offset is before start offset: %d < %d",
				stopOffset, startOffset))
	}

	// Cancel previous group subscriber if there was one.
	if previousSubscriber != nil {
		p.srv.logger.Debugf("Replacing group %s consumer %s with consumer %s for partition %s",
			groupID, previousSubscriber.consumerID, consumerID, p)
		previousSubscriber.sub.Close()
	}

	var (
		ch     = make(chan *client.Message)
		errCh  = make(chan *status.Status)
		reader commitlog.MessageReader
		err    error
	)

	if req.Reverse {
		reader, err = p.log.NewReverseReader(startOffset, false)
	} else {
		reader, err = p.log.NewReader(startOffset, false)
	}
	if err != nil {
		return nil, status.New(
			codes.Internal, fmt.Sprintf("Failed to create stream reader: %v", err))
	}

	cancel := make(chan struct{})
	p.srv.startGoroutine(p.newSubscribeLoop(ctx, groupID, consumerID, reader,
		stopOffset, ch, errCh, cancel, req.Reverse))

	sub := &subscription{
		closed: cancel,
		msgs:   ch,
		errors: errCh,
	}

	if groupID != "" {
		p.consumers[groupID] = &groupMember{
			consumerID: consumerID,
			groupEpoch: groupEpoch,
			sub:        sub,
		}
	}

	return sub, nil
}

// newSubscribeLoop returns a function to be called in a goroutine which starts
// the subscription loop.
func (p *partition) newSubscribeLoop(ctx context.Context, groupID, consumerID string,
	reader commitlog.MessageReader, stopOffset int64, ch chan<- *client.Message, errCh chan<- *status.Status,
	cancel <-chan struct{}, reverse bool) func() {

	return func() {
		// Update the active subscriber count.
		p.increaseSubscriberCount()
		defer p.decreaseSubscriberCount()
		if groupID != "" {
			defer p.removeGroupSubscriber(groupID, consumerID)
		}

		headersBuf := make([]byte, 28)
		for {
			// TODO: this could be more efficient.
			m, offset, timestamp, _, err := reader.ReadMessage(ctx, headersBuf)

			if err != nil {
				var s *status.Status
				if err == commitlog.ErrCommitLogDeleted {
					// Partition was deleted while subscribed.
					s = status.New(codes.NotFound, err.Error())
				} else if err == commitlog.ErrCommitLogClosed {
					// Partition was closed while subscribed (likely paused).
					code := codes.Internal
					if p.IsPaused() {
						code = codes.FailedPrecondition
					}
					s = status.New(code, err.Error())
				} else if err == commitlog.ErrCommitLogReadonly {
					// Partition was set to readonly while subscribed.
					s = status.New(codes.ResourceExhausted, "End of readonly partition")
				} else {
					s = status.Convert(err)
				}

				select {
				case errCh <- s:
				case <-cancel:
				}
				return
			}
			msgValue := m.Value()

			headers := m.Headers()

			// Data decryption
			if p.encryptionHandler != nil {
				// Decryption of data on server side
				decryptedMsg, err := p.encryptionHandler.Read(msgValue)

				if err != nil {
					s := status.Convert(err)
					select {
					case errCh <- s:
					case <-cancel:
					}
					return
				}

				msgValue = decryptedMsg
			}

			var (
				msg = &client.Message{
					Stream:    p.Stream,
					Partition: p.Id,
					Offset:    offset,
					Key:       m.Key(),
					Value:     msgValue,
					Timestamp: timestamp,
					Headers:   headers,
				}
			)
			select {
			case ch <- msg:
			case <-cancel:
				return
			}
			if offset == stopOffset {
				s := status.New(codes.ResourceExhausted, "Stop offset reached")

				select {
				case errCh <- s:
				case <-cancel:
				}
				return
			}
		}
	}
}

func (p *partition) removeGroupSubscriber(groupID, consumerID string) {
	p.consumersMu.Lock()
	defer p.consumersMu.Unlock()
	sub, ok := p.consumers[groupID]
	if !ok {
		return
	}
	if sub.consumerID == consumerID {
		delete(p.consumers, groupID)
	}
}

func (p *partition) getStartOffset(req *client.SubscribeRequest) (int64, *status.Status) {
	var startOffset int64
	switch req.StartPosition {
	case client.StartPosition_OFFSET:
		startOffset = req.StartOffset
	case client.StartPosition_TIMESTAMP:
		offset, err := p.log.EarliestOffsetAfterTimestamp(req.StartTimestamp)
		if err != nil {
			return startOffset, status.New(
				codes.Internal, fmt.Sprintf("Failed to lookup offset for timestamp: %v", err))
		}
		startOffset = offset
	case client.StartPosition_EARLIEST:
		startOffset = p.log.OldestOffset()
	case client.StartPosition_LATEST:
		startOffset = p.log.NewestOffset()
	case client.StartPosition_NEW_ONLY:
		startOffset = p.log.NewestOffset() + 1
	default:
		return startOffset, status.New(
			codes.InvalidArgument,
			fmt.Sprintf("Unknown StartPosition %s", req.StartPosition))
	}

	// If log is empty, next offset will be 0.
	if startOffset < 0 {
		startOffset = 0
	}

	return startOffset, nil
}

func (p *partition) getStopOffset(req *client.SubscribeRequest) (int64, *status.Status) {
	var stopOffset int64
	switch req.StopPosition {
	case client.StopPosition_STOP_ON_CANCEL:
		stopOffset = waitForNewMessages
		if p.log.IsReadonly() {
			stopOffset = p.log.NewestOffset()
		}
	case client.StopPosition_STOP_OFFSET:
		stopOffset = req.StopOffset
	case client.StopPosition_STOP_TIMESTAMP:
		var err error
		stopOffset, err = p.log.LatestOffsetBeforeTimestamp(req.StopTimestamp)
		if err != nil {
			return stopOffset, status.New(
				codes.Internal, fmt.Sprintf("Failed to lookup offset for timestamp: %v", err))
		}
	case client.StopPosition_STOP_LATEST:
		stopOffset = p.log.NewestOffset()
		if stopOffset == -1 {
			return stopOffset, status.New(codes.ResourceExhausted, "Stream is empty")
		}
	default:
		return stopOffset, status.New(
			codes.InvalidArgument,
			fmt.Sprintf("Unknown StopPosition %s", req.StopPosition))
	}

	return stopOffset, nil
}

// increaseSubscriberCount increases the number of subscribers. Partitions with
// a subscriber count greater than zero will not be auto-paused if the
// partition is idle, and the corresponding configuration option is set.
func (p *partition) increaseSubscriberCount() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.subscriberCount++
}

// decreaseSubscriberCount decreases the number of subscribers. Partitions with
// a subscriber count greater than zero will not be auto-paused if the
// partition is idle, and the corresponding configuration option is set.
func (p *partition) decreaseSubscriberCount() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.subscriberCount--
	if p.subscriberCount < 0 {
		p.subscriberCount = 0
		p.srv.logger.Errorf("Negative partition subscriber count for partition %s: %d",
			p, p.subscriberCount)
	}
}

// MessagesReceivedTimestamps returns the first and latest times a message was
// received on this partition.
func (p *partition) MessagesReceivedTimestamps() EventTimestamps {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.messagesReceivedTimestamps
}

// PauseTimestamps returns the first and latest time this partition was paused
// or resumed.
func (p *partition) PauseTimestamps() EventTimestamps {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.pauseTimestamps
}

// ReadonlyTimestamps returns the first and latest time this partition had its
// read-only status changed.
func (p *partition) ReadonlyTimestamps() EventTimestamps {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.readonlyTimestamps
}

// Notify is used to short circuit the sleep backoff a partition uses when it
// has replicated to the end of the leader's log (i.e. the log end offset).
// When a follower reaches the end of the log, it starts to sleep in between
// replication requests to avoid overloading the leader. However, this causes
// added commit latency when new messages are published to the log since the
// follower is idle. As a result, the leader will note when a follower is
// caught up and send a notification in order to wake an idle follower back up
// when new data is written to the log, or when the HW advanced past what the
// follower last learned.
func (p *partition) Notify() {
	if p.IsLeader() {
		// If we are now the leader, do nothing.
		return
	}
	select {
	case p.notify <- struct{}{}:
	default:
	}
}

// SetLeader sets the leader for the partition to the given replica and leader
// epoch. If the partition's current leader epoch is greater than the given
// epoch, this returns an error. This will also start the partition as a leader
// or follower, if applicable, unless the partition is in recovery mode or
// paused.
func (p *partition) SetLeader(leader string, epoch uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if epoch < p.LeaderEpoch {
		return fmt.Errorf("proposed leader epoch %d is less than current epoch %d",
			epoch, p.LeaderEpoch)
	}
	p.Leader = leader
	p.LeaderEpoch = epoch
	p.leaderChangedAt.Store(time.Now().UnixNano())

	if p.recovered || p.paused {
		// If this partition is being recovered, we will start the
		// leader/follower loop later. If it's paused, we won't start it til
		// it's resumed.
		return nil
	}

	return p.startLeadingOrFollowing()
}

// StartRecovered starts the partition as a leader or follower, if applicable,
// if it's in recovery mode. This should be called for each partition after the
// recovery process completes. If the partition is paused, this will be a
// no-op.
func (p *partition) StartRecovered() (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.recovered {
		return false, nil
	}
	if p.paused {
		return true, nil
	}
	if err := p.startLeadingOrFollowing(); err != nil {
		return false, err
	}
	p.recovered = false
	return true, nil
}

// startLeadingOrFollowing starts the partition as a leader or follower, if
// applicable.
func (p *partition) startLeadingOrFollowing() error {
	if p.Leader == p.srv.config.Clustering.ServerID && p.mustFence(p.LeaderEpoch) {
		// This server may have led this epoch before it restarted, with state
		// it no longer has (a log tail lost to the crash, ISR additions in
		// flight). Don't lead it: hand it off to a longer log or move to a
		// new epoch first (see fenceRestartedLeader).
		if err := p.stopLeadingOrFollowing(); err != nil {
			return err
		}
		p.fencingEpoch = p.LeaderEpoch
		p.srv.startFence(fenceKey{stream: p.Stream, partition: p.Id, epoch: p.LeaderEpoch})
		return nil
	}
	if p.Leader == p.srv.config.Clustering.ServerID {
		p.srv.logger.Debugf("Server becoming leader for partition %s, epoch: %d", p, p.LeaderEpoch)
		if err := p.becomeLeader(p.LeaderEpoch); err != nil {
			p.srv.logger.Errorf("Server failed becoming leader for partition %s: %v", p, err)
			return err
		}
	} else if p.inReplicas(p.srv.config.Clustering.ServerID) {
		p.srv.logger.Debugf("Server becoming follower for partition %s, epoch: %d", p, p.LeaderEpoch)
		if err := p.becomeFollower(); err != nil {
			p.srv.logger.Errorf("Server failed becoming follower for partition %s: %v", p, err)
			return err
		}
	}
	return nil
}

// stopLeadingOrFollowing stops the partition as a leader or follower, if
// applicable. Must be called within the scope of the partition mutex.
func (p *partition) stopLeadingOrFollowing() error {
	if p.isFollowing {
		// Stop following if previously a follower.
		if err := p.stopFollowing(); err != nil {
			return err
		}
	} else if p.isLeading {
		// If previously a leader, we need to reset.
		if err := p.stopLeading(); err != nil {
			return err
		}
	}
	return nil
}

// GetLeader returns the replica that is the partition leader and the leader
// epoch.
func (p *partition) GetLeader() (string, uint64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.Leader, p.LeaderEpoch
}

// IsLeader indicates if this server is the partition leader.
func (p *partition) IsLeader() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.isLeading
}

// TermCommitted reports whether this server leads the partition and has
// committed every message it had when its term started. Until then its HW may
// be below messages committed in an earlier term (taken from a checkpoint, or
// not yet learned from the previous leader), so a read up to the HW can miss
// them.
func (p *partition) TermCommitted() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.isLeading && p.log.HighWatermark() >= p.termStartOffset
}

// becomeLeader is called when the server has become the leader for this
// partition.
func (p *partition) becomeLeader(epoch uint64) error {
	if f := testOnBecomeLeader.get(); f != nil {
		f(p)
	}
	if err := p.stopLeadingOrFollowing(); err != nil {
		return err
	}
	// stopLeadingOrFollowing may release the partition mutex while it waits
	// for leader goroutines. If the partition started closing meanwhile, don't
	// start leading on a closed log.
	if p.closing {
		return nil
	}

	// Record the new leader epoch at the log end before answering any leader
	// epoch offset request (the handler checks isLeading under the same lock).
	// Otherwise an answer about an earlier epoch read while the first message
	// of this epoch is being written could include that message, and a
	// follower would keep its own entry at that offset. (A server never
	// continues an epoch it led before restarting: see mustFence.)
	if err := p.log.NewLeaderEpoch(epoch); err != nil {
		return errors.Wrap(err, "failed to update leader epoch on log")
	}

	// A HW past the log end (taken from the previous leader before fetching
	// the messages, or kept across a crash that lost them) would make new
	// messages at those offsets look committed before they are.
	if newest := p.log.NewestOffset(); p.log.HighWatermark() > newest {
		p.srv.logger.Warnf("Lowering HW of partition %s from %d to its log end %d on becoming leader",
			p, p.log.HighWatermark(), newest)
		p.log.OverrideHighWatermark(newest)
		if err := p.log.CheckpointHW(); err != nil {
			return errors.Wrap(err, "failed to checkpoint HW")
		}
	}

	// Start the term with this replica's offset at its log end and every
	// other ISR member's unknown. Offsets from an earlier term (this server
	// may have led before, and followers may have truncated since) must not
	// count toward the HW: followers report their offset again in this
	// epoch, after reconciling their log with this leader's.
	for id, r := range p.isr {
		if id != p.srv.config.Clustering.ServerID {
			r.setLatestOffset(-1)
		}
	}
	newest := p.log.NewestOffset()
	p.termStartOffset = newest
	rep, inISR := p.isr[p.srv.config.Clustering.ServerID]
	if inISR {
		rep.setLatestOffset(newest)
		// The only ISR member: everything in the log is committed, which is
		// what commitLoop computes on its next round (other members' offsets
		// are unknown, nothing is pending). Don't wait for a publish to
		// trigger that round: after a crash before the HW checkpoint, the HW
		// comes back below acked messages (#532). The ISR here is current as
		// of this leader change: nobody else can change the leader or ISR of
		// a partition whose ISR is only this server, and a restarted leader
		// with other replicas is fenced first (see mustFence). (Restoring
		// Raft state from a backup breaks this, as it breaks fencing.)
		if len(p.isr) == 1 && len(p.isr) >= p.minISR && p.log.HighWatermark() < newest {
			p.srv.logger.Infof("Raising HW of partition %s from %d to its log end %d: sole ISR member",
				p, p.log.HighWatermark(), newest)
			p.log.SetHighWatermark(newest)
		}
	} else {
		// This shouldn't happen - a leader should always be in the ISR
		// (corrupt snapshots, see #354, or stale ISR changes applied by
		// earlier versions). Don't add it here: the ISR is part of the
		// metadata every server must agree on, which only Raft entries may
		// change. Request it through Raft below (until then the leader is
		// left out of the commit minimum, which is safe: it has every message
		// it commits, but a minimum ISR size may block commits).
		p.srv.logger.Warnf("Leader %s not found in ISR for partition %s, requesting to be added",
			p.srv.config.Clustering.ServerID, p)
	}

	// Start message processing loop.
	recvChan := make(chan *nats.Msg, recvChannelSize)
	p.recvChan = recvChan
	p.stopLeader = make(chan struct{})
	if !inISR {
		stop := p.stopLeader
		p.srv.startGoroutine(func() { p.requestLeaderInISR(epoch, stop) })
	}
	p.srv.startGoroutineWithArgsWG(func(args ...interface{}) {
		stop := args[0].(chan struct{})
		p.messageProcessingLoop(recvChan, stop, epoch)
	}, &p.shutdown, p.stopLeader)

	// Start replicating to followers.
	p.startReplicating(epoch, p.stopLeader)

	// If a subscription below fails, stop the goroutines started above and
	// drop the subscriptions made so far. Otherwise they stay registered on
	// p.shutdown with no way to stop them, and the next stopLeading would
	// wait on them forever. We don't wait for them here: outside of shutdown
	// an error from becomeLeader makes the Raft FSM panic, so this only has to
	// leave the partition safe to close.
	var subs []*nats.Subscription
	abort := func(err error) error {
		for _, sub := range subs {
			sub.Unsubscribe()
		}
		close(p.stopLeader)
		return err
	}

	// Subscribe to the NATS subject and begin sequencing messages.
	sub, err := p.subscribePublishes(recvChan, p.stopLeader)
	if err != nil {
		return abort(errors.Wrap(err, "failed to subscribe to NATS"))
	}
	subs = append(subs, sub)
	p.sub = sub
	p.srv.nc.Flush()

	// Subscribe to the partition replication subject.
	sub, err = p.srv.ncRepl.Subscribe(p.getReplicationRequestInbox(), p.handleReplicationRequest)
	if err != nil {
		return abort(errors.Wrap(err, "failed to subscribe to replication inbox"))
	}
	subs = append(subs, sub)
	sub.SetPendingLimits(-1, -1)
	p.leaderReplSub = sub

	// Also subscribe to leader epoch offset requests subject.
	sub, err = p.srv.ncRepl.Subscribe(p.getLeaderOffsetRequestInbox(), p.handleLeaderOffsetRequest)
	if err != nil {
		return abort(errors.Wrap(err, "failed to subscribe to replication inbox"))
	}
	sub.SetPendingLimits(-1, -1)
	p.leaderOffsetSub = sub
	p.srv.ncRepl.Flush()

	// Start auto-pause timer if enabled. Capture the stop channel now: reading
	// p.stopLeader inside the goroutine races with later leader changes. Like
	// replicator.tick, this goroutine proposes Raft operations (PauseStream),
	// so it must not be registered on p.shutdown: the Raft FSM goroutine waits
	// on p.shutdown in stopLeading and would deadlock with it.
	if p.autoPauseTime > 0 {
		stop := p.stopLeader
		p.srv.startGoroutine(func() {
			p.autoPauseLoop(stop)
		})
	}

	p.isLeading = true
	p.isFollowing = false

	// Notify the cursor manager if we've become leader for a cursor partition.
	if p.Stream == cursorsStream {
		p.srv.cursors.PartitionLeaderChanged()
	}

	return nil
}

// stopLeading causes the partition to step down as leader by unsubscribing
// from the NATS subject and replication subject, stopping message processing
// and replication, and disposing the commit queue. Must be called within the
// scope of the partition mutex.
func (p *partition) stopLeading() error {
	p.pendingISR = nil

	// Unsubscribe from NATS subject (unless a leadership handoff already
	// did).
	if p.sub != nil {
		if err := p.sub.Unsubscribe(); err != nil {
			return err
		}
		p.sub = nil
	}

	// Unsubscribe from replication subject.
	if err := p.leaderReplSub.Unsubscribe(); err != nil {
		return err
	}

	// Unsubscribe from leader epoch offset subject.
	if err := p.leaderOffsetSub.Unsubscribe(); err != nil {
		return err
	}

	// Stop processing messages and replicating.
	close(p.stopLeader)

	// Mark the partition as no longer leading before releasing the mutex.
	// While we wait below, another caller (e.g. Close from server shutdown,
	// which can run concurrently with the Raft FSM) may acquire the mutex and
	// must see that leadership has already been relinquished. Otherwise it
	// would attempt to stop leading a second time, fail to unsubscribe, and
	// return an error. Callers that resume after this returns must re-check
	// p.closing before starting a new term (see close).
	p.isLeading = false

	// Capture the commit queue of the term being stopped, so we never dispose
	// a queue created by a term started while the mutex is released.
	commitQueue := p.commitQueue

	// Wait for loops to shutdown. Release mutex while we wait to avoid
	// deadlocks, since the loops acquire it. Goroutines that propose Raft
	// operations (replicator.tick, autoPauseLoop) are deliberately not
	// registered on p.shutdown: this may run on the Raft FSM goroutine.
	p.mu.Unlock()
	p.shutdown.Wait()
	p.mu.Lock()

	commitQueue.Dispose()

	return nil
}

// becomeFollower is called when the server has become a follower for this
// partition.
func (p *partition) becomeFollower() error {
	if err := p.stopLeadingOrFollowing(); err != nil {
		return err
	}
	// stopLeadingOrFollowing may release the partition mutex while it waits
	// for leader goroutines. If the partition started closing meanwhile, don't
	// start following: truncating a closed log destroys the segment on disk.
	if p.closing {
		return nil
	}

	// Values this server cached as a cursor partition leader may be
	// overwritten by the next leader.
	if p.Stream == cursorsStream {
		p.srv.cursors.PartitionLeaderChanged()
	}

	// Start the follower loop. It first truncates potentially uncommitted
	// messages from the log, then fetches from the leader. Truncation happens
	// there rather than here because it has to ask the leader, which may not
	// be ready yet, and this runs on the Raft FSM goroutine: waiting here would
	// stall all metadata changes on this server.
	p.stopFollower = make(chan struct{})
	// Capture the leader, epoch and stop channel while holding the partition
	// mutex. Reading them inside the goroutine races with later leader
	// changes: a goroutine scheduled late could pick up the next term's leader,
	// epoch and stop channel, leaving two replication loops running for that
	// term.
	var (
		leader = p.Leader
		epoch  = p.LeaderEpoch
		stop   = p.stopFollower
	)
	p.srv.logger.Debugf("Replicating partition %s from leader %s", p, leader)
	p.srv.startGoroutineWG(func() {
		p.replicationRequestLoop(leader, epoch, stop)
	}, &p.followerShutdown)

	p.isFollowing = true
	p.isLeading = false

	return nil
}

// stopFollowing causes the partition to step down as a follower by stopping
// replication requests and the leader failure detector.
func (p *partition) stopFollowing() error {
	// Stop the replication request loop and mark the partition as no longer
	// following before releasing the mutex, so a concurrent caller (e.g. Close
	// from server shutdown) sees it already stopped.
	close(p.stopFollower)
	p.isFollowing = false

	// Wait for the loop to exit, so a new term never runs concurrently with an
	// in-progress truncation or append from this one. Release the mutex while
	// waiting since the loop acquires it. The loop's blocking calls are bounded
	// by the stop channel (requests use a context cancelled on stop) or short
	// (a log truncation waits at most for a compaction to install one
	// segment: renames and reopening its index, see commitLog.Clean), and it
	// reports the leader
	// asynchronously, because this may run on the Raft FSM
	// goroutine with the metadata mutex held (e.g. DeleteStream). Callers that
	// resume after this returns must re-check p.closing (see close).
	p.mu.Unlock()
	p.followerShutdown.Wait()
	p.mu.Lock()

	return nil
}

// handleLeaderOffsetRequest is a NATS handler that's invoked when the leader
// receives a leader epoch offset request from a follower. The request will
// contain the latest leader epoch in the follower's leader epoch sequence.
// This sends the largest leader epoch in the leader's log at most the
// requested one and that epoch's last offset (see
// CommitLog.LastOffsetForLeaderEpoch), or epoch 0 if the log has no epoch at
// or below it.
//
// Only the current leader answers; anyone else stays silent. A server that
// is no longer leading but still subscribed (an old leader that hasn't applied
// the leader change yet) must not hand the follower its own log end, which may
// include uncommitted entries. It must not reply at all either: a request takes
// the first reply, so an immediate refusal would beat the real leader's answer
// every time, and the follower would end up reporting a healthy leader.
//
// A request carries the requester's partition leader epoch. The answer is
// valid if this server leads in that epoch or a later one (the requester is
// just behind on the leader change). A server leading in an older epoch is
// stale. Requests without an epoch (earlier versions, unsupported) aren't
// answered.
func (p *partition) handleLeaderOffsetRequest(msg *nats.Msg) {
	req, err := proto.UnmarshalLeaderEpochOffsetRequest(msg.Data)
	if err != nil {
		p.srv.logger.Errorf("Invalid leader epoch offset request for partition %s: %v", p, err)
		return
	}
	// Hold the read lock while reading the log so the answer comes from a
	// log this server is leading, not one it just started following.
	p.mu.RLock()
	if !p.isLeading || req.CurrentLeaderEpoch == 0 || req.CurrentLeaderEpoch > p.LeaderEpoch {
		p.mu.RUnlock()
		return
	}
	leaderEpoch, endOffset := p.log.LastOffsetForLeaderEpoch(req.LeaderEpoch)
	p.mu.RUnlock()

	resp, err := proto.MarshalLeaderEpochOffsetResponse(&proto.LeaderEpochOffsetResponse{
		EndOffset:   endOffset,
		LeaderEpoch: leaderEpoch,
	})
	if err != nil {
		panic(err)
	}
	if err := msg.Respond(resp); err != nil {
		p.srv.logger.Errorf("Failed to respond to leader offset request: %v", err)
	}
}

// handleReplicationRequest is a NATS handler that's invoked when the leader
// receives a replication request from a follower. It will send messages to the
// NATS subject specified on the request.
func (p *partition) handleReplicationRequest(msg *nats.Msg) {
	received := time.Now()
	req, err := proto.UnmarshalReplicationRequest(msg.Data)
	if err != nil {
		p.srv.logger.Errorf("Invalid replication request for partition %s: %v", p, err)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pause {
		return
	}
	if req.LeaderEpoch != p.LeaderEpoch {
		// This could indicate either another leader was elected (e.g. if this
		// node was somehow partitioned from the rest of the ISR) or the
		// follower is still trying to replicate from a previous leader. In
		// either case, drop the request.
		p.srv.logger.Warnf("Received replication request for partition %s from replica %s "+
			"in leader epoch %d, but current leader epoch is %d",
			p, req.ReplicaID, req.LeaderEpoch, p.LeaderEpoch)
		return
	}
	if _, ok := p.replicas[req.ReplicaID]; !ok {
		p.srv.logger.Warnf("Received replication request for partition %s from non-replica %s",
			p, req.ReplicaID)
		return
	}
	replicator, ok := p.replicators[req.ReplicaID]
	if !ok {
		panic(fmt.Sprintf("No replicator for partition %s and replica %s", p, req.ReplicaID))
	}
	replicator.request(replicationRequest{req, msg, received})
}

// handleReplicationResponse is a NATS handler that's invoked when a follower
// receives a replication response from the leader. This response will contain
// the leader epoch, leader HW, and (optionally) messages to replicate.
func (p *partition) handleReplicationResponse(msg *nats.Msg) int {
	leaderEpoch, hw, data, err := proto.UnmarshalReplicationResponse(msg.Data)
	if err != nil {
		p.srv.logger.Warnf("Invalid replication response for partition %s: %s", p, err)
		return 0
	}

	p.mu.RLock()
	if !p.isFollowing {
		p.mu.RUnlock()
		return 0
	}

	if p.LeaderEpoch != leaderEpoch {
		p.mu.RUnlock()
		return 0
	}
	p.mu.RUnlock()

	// Update HW from leader's HW.
	p.log.SetHighWatermark(hw)

	if len(data) == 0 {
		return 0
	}

	// We should have at least 28 bytes for headers.
	if len(data) <= 28 {
		p.srv.logger.Warnf("Invalid replication response for partition %s", p)
		return 0
	}
	offset := int64(proto.Encoding.Uint64(data[:8]))
	if offset < p.log.NewestOffset()+1 {
		return 0
	}
	offsets, err := p.log.AppendMessageSet(data)
	if err != nil {
		panic(fmt.Errorf("Failed to replicate data to log %s: %v", p, err))
	}
	return len(offsets)
}

// getReplicationRequestInbox returns the NATS subject to send replication
// requests to.
func (p *partition) getReplicationRequestInbox() string {
	return p.srv.replicationRequestSubject(p.Stream, p.Id)
}

// getLeaderOffsetRequestInbox returns the NATS subject to send leader epoch
// offset requests to.
func (p *partition) getLeaderOffsetRequestInbox() string {
	return p.srv.leaderOffsetRequestSubject(p.Stream, p.Id)
}

// autoPauseLoop is a long-running loop the leader runs to check if the
// partition should be automatically paused due to inactivity.
func (p *partition) autoPauseLoop(stop <-chan struct{}) {
	timer := time.NewTimer(p.autoPauseTime)
	defer timer.Stop()
	for {
		select {
		case <-stop:
			return
		case <-timer.C:
		}

		p.mu.RLock()
		latestReceivedElapsed := time.Since(p.messagesReceivedTimestamps.latestTime)
		subsAllowPausing := !p.autoPauseDisableIfSubscribers || p.subscriberCount == 0
		p.mu.RUnlock()

		if latestReceivedElapsed > p.autoPauseTime && subsAllowPausing {
			p.srv.logger.Infof("Partition %s has not received a message in over %s, "+
				"auto pausing partition", p, p.autoPauseTime)
			if err := p.requestPause(); err != nil {
				p.srv.logger.Errorf("Failed to auto pause partition %s: %v", p, err)
			}
		}

		timer.Reset(computeTick(latestReceivedElapsed, p.autoPauseTime))
	}
}

// requestPause sends a request to pause the partition.
func (p *partition) requestPause() error {
	if e := p.srv.metadata.PauseStream(context.Background(), &proto.PauseStreamOp{
		Stream:     p.Stream,
		Partitions: []int32{p.Id},
		ResumeAll:  false,
	}); e != nil {
		return e.Err()
	}
	return nil
}

// messageProcessingLoop is a long-running loop that processes messages
// received on the given channel until the stop channel is closed. This will
// attempt to batch messages up before writing them to the commit log. Once
// written to the write-ahead log, a marker is written to the commit queue to
// indicate it's pending commit. Once the ISR has replicated the message, the
// leader commits it by removing it from the queue and sending an
// acknowledgement to the client.
func (p *partition) messageProcessingLoop(recvChan <-chan *nats.Msg, stop <-chan struct{},
	leaderEpoch uint64) {

	var (
		msg       *nats.Msg
		batchSize = p.srv.config.BatchMaxMessages
		batchWait = p.srv.config.BatchMaxTime
		msgBatch  = make([]*commitlog.Message, 0, batchSize)
	)
	// If Concurrency Control is enabled, then the message will be appended one by one.
	// This is to ensure no conflict between each message.
	if p.log.IsConcurrencyControlEnabled() {
		batchSize = 1
	}

	for {
		msgBatch = msgBatch[:0]
		select {
		case <-stop:
			return
		case msg = <-recvChan:
		}

		m := p.toCommitLogMessage(msg, leaderEpoch)
		if m == nil {
			continue
		}
		p.mu.Lock()
		p.messagesReceivedTimestamps.update()
		p.mu.Unlock()

		if p.encryptionHandler != nil {
			// Encrypt value
			encryptedValue, err := p.encryptionHandler.Seal(m.Value)

			if err != nil {
				p.sendAck(m.AckInbox, p.newAck(m, 0, client.Ack_ENCRYPTION))
				p.srv.logger.Errorf("Failed to encrypt message %s: %v", p, err)
				continue
			}
			// Set encrypted value
			m.Value = encryptedValue
		}

		// Reject messages that are larger than the max replication size.
		if int64(len(msg.Data)) > p.srv.config.Clustering.ReplicationMaxBytes {
			p.sendTooLargeNack(m)
			continue
		}
		msgBatch = append(msgBatch, m)
		remaining := batchSize - 1

		// Fill the batch up to the max batch size or until timeout.
		// Use a timer-based approach for efficient batching.
		var batchTimer *time.Timer
		var batchTimerC <-chan time.Time
		if batchWait > 0 {
			batchTimer = time.NewTimer(batchWait)
			batchTimerC = batchTimer.C
		}

	batchLoop:
		for remaining > 0 {
			// First, drain any immediately available messages without blocking
			select {
			case msg = <-recvChan:
				m := p.toCommitLogMessage(msg, leaderEpoch)
				if m == nil {
					continue batchLoop
				}

				if p.encryptionHandler != nil {
					encryptedValue, err := p.encryptionHandler.Seal(m.Value)
					if err != nil {
						p.sendAck(m.AckInbox, p.newAck(m, 0, client.Ack_ENCRYPTION))
						p.srv.logger.Errorf("Failed to encrypt message %s: %v", p, err)
						continue batchLoop
					}
					m.Value = encryptedValue
				}
				if int64(len(msg.Data)) > p.srv.config.Clustering.ReplicationMaxBytes {
					p.sendTooLargeNack(m)
					continue batchLoop
				}
				msgBatch = append(msgBatch, m)
				remaining--
			default:
				// No more immediately available messages
				if batchWait == 0 {
					// No batch wait configured, dispatch now
					break batchLoop
				}
				// Wait for more messages or timeout
				select {
				case msg = <-recvChan:
					m := p.toCommitLogMessage(msg, leaderEpoch)
					if m == nil {
						continue batchLoop
					}

					if p.encryptionHandler != nil {
						encryptedValue, err := p.encryptionHandler.Seal(m.Value)
						if err != nil {
							p.sendAck(m.AckInbox, p.newAck(m, 0, client.Ack_ENCRYPTION))
							p.srv.logger.Errorf("Failed to encrypt message %s: %v", p, err)
							continue batchLoop
						}
						m.Value = encryptedValue
					}
					if int64(len(msg.Data)) > p.srv.config.Clustering.ReplicationMaxBytes {
						p.sendTooLargeNack(m)
						continue batchLoop
					}
					msgBatch = append(msgBatch, m)
					remaining--
				case <-batchTimerC:
					// Batch timeout reached, dispatch what we have
					break batchLoop
				case <-stop:
					if batchTimer != nil {
						batchTimer.Stop()
					}
					return
				}
			}
		}

		// Stop the timer if it was created
		if batchTimer != nil {
			batchTimer.Stop()
		}

		// Write uncommitted messages to log.
		offsets, err := p.log.Append(msgBatch)
		if err != nil {

			// AckErr should be dispatched if ErrIncorrectOffset is raised.
			if errors.Is(err, commitlog.ErrIncorrectOffset) {
				msg := msgBatch[0]
				p.sendAck(msg.AckInbox, p.newAck(msg, 0, client.Ack_INCORRECT_OFFSET))
			}
			p.srv.logger.Errorf("Failed to append to log %s: %v", p, err)
			continue
		}

		// Track if we can use the fast path (RF=1 with no AckPolicy_ALL messages).
		useFastPath := p.ReplicationFactor == 1
		for i, msg := range msgBatch {
			if msg.AckPolicy == client.AckPolicy_ALL {
				useFastPath = false
			}
			p.processPendingMessage(offsets[i], msg)
		}

		// Fast path for RF=1: update high watermark once per batch instead of
		// going through the commit queue. This avoids queue overhead when there's
		// no replication to coordinate.
		if useFastPath {
			p.log.SetHighWatermark(offsets[len(offsets)-1])
		}

		// Update this replica's latest offset.
		p.updateISRLatestOffset(
			p.srv.config.Clustering.ServerID,
			offsets[len(offsets)-1],
		)
	}
}

// processPendingMessage sends an ack if the message's AckPolicy is LEADER and
// adds the pending message to the commit queue. Messages are removed from the
// queue and committed when the entire ISR has replicated them.
func (p *partition) processPendingMessage(offset int64, msg *commitlog.Message) {
	ack := p.newAck(msg, offset, client.Ack_OK)
	if msg.AckPolicy == client.AckPolicy_LEADER {
		// Send the ack now since AckPolicy_LEADER means we ack as soon as the
		// leader has written the message to its WAL.
		p.sendAck(msg.AckInbox, ack)
	}

	// Fast path: skip commit queue for RF=1 when ack policy doesn't require
	// waiting for replication (LEADER or NONE). The ack is already sent above
	// for LEADER, and NONE doesn't need any ack. The commit queue is only
	// needed for AckPolicy_ALL which requires waiting for ISR replication.
	// Note: High watermark is updated once per batch in messageProcessingLoop,
	// not per message, to avoid contention.
	if p.ReplicationFactor == 1 && msg.AckPolicy != client.AckPolicy_ALL {
		return
	}

	if err := p.commitQueue.Put(&pendingAck{inbox: msg.AckInbox, ack: ack}); err != nil {
		// An error here indicates the queue was disposed as a result of the
		// leader stepping down.
		p.srv.logger.Errorf("Failed to add message to commit queue for partition %s: %v", p, err)
	}
}

// startReplicating starts a long-running goroutine which handles committing
// messages in the commit queue and a replication goroutine for each replica.
func (p *partition) startReplicating(epoch uint64, stop chan struct{}) {
	if p.ReplicationFactor > 1 {
		p.srv.logger.Debugf("Replicating partition %s to followers", p)
	}
	p.commitQueue = queue.New(100)
	p.srv.startGoroutineWG(func() {
		p.commitLoop(stop)
	}, &p.shutdown)

	p.replicators = make(map[string]*replicator, len(p.replicas)-1)
	p.pendingISR = make(map[string]*pendingExpand)
	for replica := range p.replicas {
		if replica == p.srv.config.Clustering.ServerID {
			// Don't replicate to ourselves.
			continue
		}
		r := newReplicator(epoch, replica, p)
		p.replicators[replica] = r
		p.srv.api.startGoroutineWithArgsWG(func(args ...interface{}) {
			args[0].(*replicator).start(stop)
		}, &p.shutdown, r)
	}
}

// commitLoop is a long-running loop which checks to see if messages in the
// commit queue can be committed and, if so, removes them from the queue and
// sends client acks. It runs until the stop channel is closed.
func (p *partition) commitLoop(stop chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-p.commitCheck:
		}

		p.mu.RLock()

		// Check if the ISR size is below the minimum ISR size. If it is, we
		// cannot commit any messages.
		isrSize := len(p.isr)
		if isrSize < p.minISR {
			p.mu.RUnlock()
			p.srv.logger.Errorf(
				"Unable to commit messages for partition %s, ISR size (%d) below minimum (%d)",
				p, isrSize, p.minISR)
			continue
		}

		// Commit all messages in the queue that have been replicated by all
		// replicas in the ISR. Do this by taking the min of all latest offsets
		// in the ISR, updating the HW, and acking queue entries.
		// Replicas whose addition to the ISR this leader requested count too:
		// once added (possibly on the metadata leader first), they must have
		// every committed message.
		latestOffsets := make([]int64, 0, isrSize+len(p.pendingISR))
		for _, replica := range p.isr {
			latestOffsets = append(latestOffsets, replica.getLatestOffset())
		}
		for _, pe := range p.pendingISR {
			offset := int64(-1)
			if fetched, last := pe.replicator.lastReport(); fetched {
				offset = last
			}
			latestOffsets = append(latestOffsets, offset)
		}
		// Keep the lock until the HW is set, so a replica can't be marked
		// pending against a HW this round is about to pass.
		minLatest := min(latestOffsets)
		p.log.SetHighWatermark(minLatest)
		// Wake idle followers that haven't learned the HW (see
		// replicator.hwAdvanced), outside the lock.
		var wake []string
		hw := p.log.HighWatermark()
		for replica, r := range p.replicators {
			if r.hwAdvanced(hw) {
				wake = append(wake, replica)
			}
		}
		p.mu.RUnlock()
		for _, replica := range wake {
			p.sendPartitionNotification(replica)
		}
		committed, err := p.commitQueue.TakeUntil(func(pending interface{}) bool {
			return pending.(*pendingAck).ack.Offset <= minLatest
		})

		// An error here indicates the queue was disposed as a result of the
		// leader stepping down.
		if err != nil {
			return
		}

		if len(committed) == 0 {
			continue
		}

		// Ack any committed entries (if applicable).
		for _, pending := range committed {
			pa := pending.(*pendingAck)
			// Only send an ack if the AckPolicy is ALL.
			if pa.ack.AckPolicy == client.AckPolicy_ALL {
				p.sendAck(pa.inbox, pa.ack)
			}
		}
	}
}

// pendingAck is a message in the commit queue: its ack, and the inbox the
// ack goes to once the message is committed.
type pendingAck struct {
	inbox string
	ack   *client.Ack
}

// newAck returns the ack for a message published to this partition, with the
// given offset (0 if it wasn't appended) and error (Ack_OK if none).
func (p *partition) newAck(m *commitlog.Message, offset int64, ackErr client.Ack_Error) *client.Ack {
	return &client.Ack{
		Stream:             p.Stream,
		Partition:          p.Id,
		Offset:             offset,
		CorrelationId:      m.CorrelationID,
		AckPolicy:          m.AckPolicy,
		ReceptionTimestamp: m.Timestamp,
		AckError:           ackErr,
	}
}

// sendAck publishes an ack, with its commit timestamp, to the given inbox. If
// the inbox is empty, this does nothing.
func (p *partition) sendAck(inbox string, ack *client.Ack) {
	ack.CommitTimestamp = timestamp()
	p.publishAck(inbox, ack)
}

// publishAck publishes an ack to the given inbox, if any.
func (p *partition) publishAck(inbox string, ack *client.Ack) {
	if inbox == "" {
		return
	}
	data, err := proto.MarshalAck(ack)
	if err != nil {
		panic(err)
	}
	if err := p.srv.ncAcks.Publish(inbox, data); err != nil {
		p.srv.logger.Errorf("Error sending ack for partition %s: %v", p, err)
	}
}

// sendTooLargeNack publishes an ack containing an error indicating the message
// exceeded the max replication size to the specified AckInbox. If no AckInbox
// is set, this does nothing.
func (p *partition) sendTooLargeNack(msg *commitlog.Message) {
	p.srv.logger.Errorf(
		"Rejecting message received on partition %s that exceeds clustering.replication.max.bytes (%d)",
		p, p.srv.config.Clustering.ReplicationMaxBytes)
	p.publishAck(msg.AckInbox, p.newAck(msg, 0, client.Ack_TOO_LARGE))
}

// replicationRequestLoop is a long-running loop which sends replication
// requests to the partition leader, handles replicating messages, and checks
// the health of the leader.
func (p *partition) replicationRequestLoop(leader string, epoch uint64, stop <-chan struct{}) {
	// Requests use a context cancelled when stop closes, so stopFollowing
	// (which waits for this loop) doesn't wait out request timeouts. This is a
	// plain goroutine rather than startGoroutine, which doesn't start anything
	// once the server is shutting down; it exits when this loop returns.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-stop:
			cancel()
		case <-ctx.Done():
		}
	}()

	var (
		leaderLastSeen = time.Now()
		reporting      int32
	)

	// Truncate potentially uncommitted messages before fetching anything.
	// Fetching from a log that may have diverged from the leader would extend
	// the divergence.
	if !p.truncateUncommitted(ctx, leader, epoch, stop, &leaderLastSeen, &reporting) {
		return
	}

	backoff := replicaRetryMinBackoff
	for {
		select {
		case <-stop:
			return
		default:
		}

		replicated, err := p.sendReplicationRequest(ctx, epoch)
		if err != nil {
			// Check if the loop has since been stopped. This is possible, for
			// example, if another leader was since elected.
			select {
			case <-stop:
				return
			default:
			}
			p.srv.logger.Errorf(
				"Error sending replication request for partition %s: %v", p, err)
		} else {
			leaderLastSeen = time.Now()
			backoff = replicaRetryMinBackoff
		}

		// Check if leader has exceeded max leader timeout.
		p.checkLeaderHealth(leader, epoch, leaderLastSeen, &reporting)

		if err != nil {
			// Retry soon rather than after the idle wait: a leader that just
			// took over may not be subscribed yet, and commits wait on us.
			if !sleepOrStop(stop, backoff) {
				return
			}
			backoff = nextReplicaRetryBackoff(backoff)
			continue
		}

		// If there is more data, continue replicating.
		if replicated > 0 {
			continue
		}

		// If we are caught up with the leader, wait for data.
		wait := p.computeReplicaFetchSleep()
		select {
		case <-stop:
			return
		case <-time.After(wait):
			// Check in with leader to maintain health status.
			continue
		case <-p.notify:
			// Leader has signalled more data is available, or a HW
			// advance.
			continue
		}
	}
}

// sleepOrStop sleeps for d and returns true, or returns false as soon as stop
// is closed.
func sleepOrStop(stop <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}

// nextReplicaRetryBackoff doubles the given backoff, capped at
// replicaRetryMaxBackoff.
func nextReplicaRetryBackoff(backoff time.Duration) time.Duration {
	backoff *= 2
	if backoff > replicaRetryMaxBackoff {
		backoff = replicaRetryMaxBackoff
	}
	return backoff
}

// checkLeaderHealth checks if the leader has responded within
// ReplicaMaxLeaderTimeout and, if not, reports the leader to the controller.
// The report runs asynchronously, at most one at a time per follower loop
// (tracked by reporting): it can block on the metadata mutex and on Raft, and
// the follower loop must stay stoppable because stopFollowing waits for it,
// possibly on the Raft FSM goroutine with the metadata mutex held.
func (p *partition) checkLeaderHealth(leader string, epoch uint64, leaderLastSeen time.Time, reporting *int32) {
	lastSeenElapsed := time.Since(leaderLastSeen)
	if lastSeenElapsed <= p.srv.config.Clustering.ReplicaMaxLeaderTimeout {
		return
	}
	if !atomic.CompareAndSwapInt32(reporting, 0, 1) {
		// A report is already in flight.
		return
	}
	// Leader has not sent a response in ReplicaMaxLeaderTimeout, so report it
	// to controller.
	p.srv.logger.Errorf("Leader %s for partition %s exceeded max leader timeout "+
		"(last seen: %s), reporting leader to controller",
		leader, p, lastSeenElapsed)
	req := &proto.ReportLeaderOp{
		Stream:      p.Stream,
		Partition:   p.Id,
		Replica:     p.srv.config.Clustering.ServerID,
		Leader:      leader,
		LeaderEpoch: epoch,
	}
	p.srv.startGoroutine(func() {
		defer atomic.StoreInt32(reporting, 0)
		if err := p.srv.metadata.ReportLeader(context.Background(), req); err != nil {
			p.srv.logger.Errorf("Failed to report leader %s for partition %s: %s",
				leader, p, err.Err())
		}
	})
}

// computeReplicaFetchSleep calculates the time to backoff before sending
// another replication request.
func (p *partition) computeReplicaFetchSleep() time.Duration {
	sleep := p.srv.config.Clustering.ReplicaMaxIdleWait
	// Subtract some random jitter from the max wait time.
	return sleep - time.Duration(rand.Intn(2000))*time.Millisecond
}

// sendReplicationRequest sends a replication request to the partition leader
// and processes the response. It returns an int indicating the number of
// messages that were replicated. Zero (without an error) indicates the
// follower is caught up with the leader.
func (p *partition) sendReplicationRequest(ctx context.Context, leaderEpoch uint64) (int, error) {
	data, err := proto.MarshalReplicationRequest(&proto.ReplicationRequest{
		ReplicaID:   p.srv.config.Clustering.ServerID,
		Offset:      p.log.NewestOffset(),
		LeaderEpoch: leaderEpoch,
	})
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(ctx, p.srv.config.Clustering.ReplicaFetchTimeout)
	defer cancel()
	resp, err := p.srv.ncRepl.RequestWithContext(ctx, p.getReplicationRequestInbox(), data)
	if err != nil {
		return 0, err
	}
	return p.handleReplicationResponse(resp), nil
}

// truncateUncommitted reconciles the follower's log with the leader's before
// fetching, removing potentially uncommitted messages that diverge from it
// (see reconcileWithLeader).
//
// Requests to the leader are retried until it answers or stop is closed. A
// leader that just took over may not be subscribed yet (no responders) or may
// be slow (timeout); neither is a reason to give up. Failed attempts don't
// count as hearing from the leader, so a leader that never answers is still
// reported after ReplicaMaxLeaderTimeout. It returns false if stop was closed
// before the log was reconciled.
func (p *partition) truncateUncommitted(ctx context.Context, leader string, epoch uint64,
	stop <-chan struct{}, leaderLastSeen *time.Time, reporting *int32) bool {

	ask := func(asked uint64) (uint64, int64, error) {
		backoff := replicaRetryMinBackoff
		for {
			leaderEpoch, endOffset, err := p.sendLeaderOffsetRequest(ctx, asked, epoch)
			if err == nil {
				*leaderLastSeen = time.Now()
				return leaderEpoch, endOffset, nil
			}
			select {
			case <-stop:
				return 0, 0, errReconcileStopped
			default:
			}
			if errors.Is(err, errMalformedLeaderOffsetResponse) {
				return 0, 0, err
			}
			p.srv.logger.Warnf("Failed to fetch last offset for leader epoch for partition %s "+
				"from leader %s, retrying: %v", p, leader, err)
			p.checkLeaderHealth(leader, epoch, *leaderLastSeen, reporting)
			if !sleepOrStop(stop, backoff) {
				return 0, 0, errReconcileStopped
			}
			backoff = nextReplicaRetryBackoff(backoff)
		}
	}
	truncate := func(offset int64) error {
		p.srv.logger.Debugf("Truncating log for partition %s at offset %d", p, offset)
		p.truncateLog(offset)
		return nil
	}

	switch err := reconcileWithLeader(p.log, ask, truncate); {
	case err == nil:
		*leaderLastSeen = time.Now()
		return true
	case errors.Is(err, errReconcileStopped):
		return false
	default:
		// A malformed response (or one with an epoch above the asked one)
		// isn't something a retry fixes. Fall back to HW truncation.
		// TODO: Should this be configurable since there is potential for
		// data loss or replica divergence?
		p.srv.logger.Errorf("Falling back to HW truncation for partition %s: %v", p, err)
		p.truncateLog(p.log.HighWatermark() + 1)
		return true
	}
}

// truncateLog truncates the log at the given offset (a no-op for messages if
// it's past the end, but leader epochs starting there are still dropped). A
// closed log means the partition is closing, which also stops this follower;
// any other failure leaves the log in an unknown state, so it is fatal, as it
// was when truncation ran during the leader change itself.
func (p *partition) truncateLog(offset int64) {
	if err := p.log.Truncate(offset); err != nil {
		if errors.Is(err, commitlog.ErrCommitLogClosed) {
			return
		}
		panic(fmt.Errorf("failed to truncate log %s to offset %d: %v", p, offset, err))
	}
}

// sendLeaderOffsetRequest asks the partition leader for the largest leader
// epoch in its log at most the given one, and that epoch's last offset.
// currentEpoch is this follower's view of the partition leader epoch; servers
// not leading in it (or a later epoch) don't answer, so the request times out
// or finds no responders.
func (p *partition) sendLeaderOffsetRequest(ctx context.Context, leaderEpoch, currentEpoch uint64) (uint64, int64, error) {
	data, err := proto.MarshalLeaderEpochOffsetRequest(&proto.LeaderEpochOffsetRequest{
		LeaderEpoch:        leaderEpoch,
		CurrentLeaderEpoch: currentEpoch,
	})
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	resp, err := p.srv.ncRepl.RequestWithContext(ctx, p.getLeaderOffsetRequestInbox(), data)
	if err != nil {
		return 0, 0, err
	}
	offsetResp, err := proto.UnmarshalLeaderEpochOffsetResponse(resp.Data)
	if err != nil {
		return 0, 0, fmt.Errorf("%w: %v", errMalformedLeaderOffsetResponse, err)
	}
	return offsetResp.LeaderEpoch, offsetResp.EndOffset, nil
}

// inISR indicates if the given replica is in the current in-sync replicas set.
func (p *partition) inISR(replica string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	_, ok := p.isr[replica]
	return ok
}

// inReplicas indicates if the given broker is a replica for the partition.
func (p *partition) inReplicas(id string) bool {
	_, ok := p.replicas[id]
	return ok
}

// RemoveFromISR removes the given replica from the in-sync replicas set. It
// returns an error if the broker is not a partition replica. This will also
// insert a check to see if pending messages need to be committed since the ISR
// shrank.
func (p *partition) RemoveFromISR(replica string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.inReplicas(replica) {
		return fmt.Errorf("%s not a replica", replica)
	}
	delete(p.isr, replica)
	delete(p.pendingISR, replica)
	if r, ok := p.replicators[replica]; ok && p.isLeading {
		// It rejoins only after fetching again, with every committed message.
		r.removedFromISR()
	}

	// Also update the ISR on the protobuf so this state is persisted.
	p.Isr = make([]string, 0, len(p.isr))
	for replica := range p.isr {
		p.Isr = append(p.Isr, replica)
	}

	// Check if ISR went below minimum ISR size. This is important for
	// operators to be aware of.
	isrSize := len(p.isr)
	if !p.belowMinISR && isrSize < p.minISR {
		logf := p.srv.logger.Errorf
		if p.recovered {
			// Replaying the Raft log at startup: this is history (the
			// matching recovery is logged at info level).
			logf = p.srv.logger.Debugf
		}
		logf("ISR for partition %s has shrunk below minimum size %d, currently %d",
			p, p.minISR, isrSize)
		p.belowMinISR = true
	}

	// We may need to commit messages since the ISR shrank.
	if p.isLeading {
		select {
		case p.commitCheck <- struct{}{}:
		default:
		}
	}

	return nil
}

// forgetReplica drops what this partition (as leader) knows of the given
// replica's log: an earlier incarnation of it lost its data, so neither a
// pending addition to the ISR nor its fetch progress applies any more. It
// rejoins the ISR only after fetching again.
func (p *partition) forgetReplica(replica string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.pendingISR, replica)
	if r, ok := p.replicators[replica]; ok && p.isLeading {
		r.removedFromISR()
	}
}

// AddToISR adds the given replica to the in-sync replicas set. It returns an
// error if the broker is not a partition replica. On the leader, the replica
// is no longer pending, its offset starts from what it reported in this term,
// and the commit loop is woken.
func (p *partition) AddToISR(rep string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.inReplicas(rep) {
		return fmt.Errorf("%s not a replica", rep)
	}
	offset := int64(-1)
	if p.isLeading {
		// Start from what the replica reported in this term (the leader
		// counted it while its addition was pending), so commits don't wait
		// for its next fetch. The leader itself has its whole log.
		if rep == p.srv.config.Clustering.ServerID {
			offset = p.log.NewestOffset()
		} else if r, ok := p.replicators[rep]; ok {
			if fetched, last := r.lastReport(); fetched {
				offset = last
			}
		}
	}
	p.isr[rep] = &replica{offset: offset}
	delete(p.pendingISR, rep)
	if p.isLeading {
		select {
		case p.commitCheck <- struct{}{}:
		default:
		}
	}

	// Also update the ISR on the protobuf so this state is persisted.
	p.Isr = make([]string, 0, len(p.isr))
	for replica := range p.isr {
		p.Isr = append(p.Isr, replica)
	}

	// Check if ISR recovered from being below the minimum ISR size.
	isrSize := len(p.isr)
	if p.belowMinISR && isrSize >= p.minISR {
		p.srv.logger.Infof("ISR for partition %s has recovered from being below minimum size %d, currently %d",
			p, p.minISR, isrSize)
		p.belowMinISR = false
	}

	return nil
}

// GetEpoch returns the current partition epoch. The epoch is a monotonically
// increasing number which increases when a change is made to the partition. This
// is used to determine if an operation is outdated.
func (p *partition) GetEpoch() uint64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.Epoch
}

// SetEpoch sets the current partition epoch. See GetEpoch for information on the
// epoch's purpose. Pending ISR additions requested at an earlier epoch can no
// longer apply: replicas still in sync stay pending at the new epoch and are
// proposed again right away; the others stop counting.
func (p *partition) SetEpoch(epoch uint64) {
	p.mu.Lock()
	p.Epoch = epoch
	// An addition requested at an earlier epoch can never apply now (it names
	// the epoch it expects): stop counting the replica.
	cleared := false
	for rep, pe := range p.pendingISR {
		if _, inISR := p.isr[rep]; inISR || pe.expectedEpoch >= epoch {
			continue
		}
		if fetched, last := pe.replicator.lastReport(); p.isLeading && fetched && last >= p.log.HighWatermark() {
			// Still in sync: keep counting it, at the new epoch, and
			// propose again now rather than on its next tick.
			pe.expectedEpoch = epoch
			pe.replicator.signalPropose()
			continue
		}
		delete(p.pendingISR, rep)
		cleared = true
	}
	if cleared && p.isLeading {
		select {
		case p.commitCheck <- struct{}{}:
		default:
		}
	}
	p.mu.Unlock()
}

// Marshal serializes the partition into a byte slice.
func (p *partition) Marshal() []byte {
	p.mu.RLock()
	defer p.mu.RUnlock()
	data, err := p.Partition.Marshal()
	if err != nil {
		panic(err)
	}
	return data
}

// ISRSize returns the current number of replicas in the in-sync replicas set.
func (p *partition) ISRSize() int {
	p.mu.RLock()
	size := len(p.isr)
	p.mu.RUnlock()
	return size
}

// GetISR returns the in-sync replicas set.
func (p *partition) GetISR() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	isr := make([]string, 0, len(p.isr))
	for replica := range p.isr {
		isr = append(isr, replica)
	}
	return isr
}

// GetReplicas returns the list of all brokers which are replicas for the
// partition.
func (p *partition) GetReplicas() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	replicas := make([]string, 0, len(p.replicas))
	for replica := range p.replicas {
		replicas = append(replicas, replica)
	}
	return replicas
}

// requestLeaderInISR asks the metadata leader to add this server, leading the
// partition in the given epoch, to the partition's ISR, retrying until it's
// added, the request is refused for good, or stop is closed.
func (p *partition) requestLeaderInISR(epoch uint64, stop <-chan struct{}) {
	backoff := replicaRetryMinBackoff
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		go func() {
			// Don't hold up the term ending (or server shutdown, which
			// waits for this goroutine) for the whole timeout.
			select {
			case <-stop:
				cancel()
			case <-ctx.Done():
			}
		}()
		st := p.srv.metadata.ExpandISR(ctx, &proto.ExpandISROp{
			Stream:       p.Stream,
			Partition:    p.Id,
			ReplicaToAdd: p.srv.config.Clustering.ServerID,
			Leader:       p.srv.config.Clustering.ServerID,
			LeaderEpoch:  epoch,
		})
		cancel()
		if st == nil {
			return
		}
		if st.Code() == codes.FailedPrecondition {
			// Already in the ISR, or no longer leading in this epoch.
			p.srv.logger.Debugf("Not adding leader to ISR for partition %s: %s", p, st.Message())
			return
		}
		p.srv.logger.Warnf("Failed to add leader to ISR for partition %s, retrying: %s", p, st.Message())
		if !sleepOrStop(stop, backoff) {
			return
		}
		backoff = nextReplicaRetryBackoff(backoff)
	}
}

// updateISRLatestOffset updates the given replica's latest log offset. When a
// replica's latest log offset increases, we check to see if anything in the
// commit queue can be committed.
func (p *partition) updateISRLatestOffset(replica string, offset int64) {
	p.mu.RLock()
	rep, inISR := p.isr[replica]
	_, pending := p.pendingISR[replica]
	p.mu.RUnlock()
	if !inISR {
		if pending {
			// Not in the ISR, but its addition is pending: its progress
			// (recorded by its replicator) may let the leader commit.
			select {
			case p.commitCheck <- struct{}{}:
			default:
			}
		}
		return
	}
	if rep.updateLatestOffset(offset) {
		// If offset updated, we may need to commit messages.
		select {
		case p.commitCheck <- struct{}{}:
		default:
		}
	}
}

// sendPartitionNotification sends a message to the given partition replica to
// wake it if it's idle: new data is available in the log, or the HW advanced.
func (p *partition) sendPartitionNotification(replica string) {
	req, err := proto.MarshalPartitionNotification(&proto.PartitionNotification{
		Stream:    p.Stream,
		Partition: p.Id,
	})
	if err != nil {
		panic(err)
	}
	if err := p.srv.ncRepl.Publish(p.srv.getPartitionNotificationInbox(replica), req); err != nil {
		p.srv.logger.Errorf("Error sending notification to replica %s for partition %s: %v",
			replica, p, err)
	}
}

// pauseReplication stops replication on the leader. This is for unit testing
// purposes only.
func (p *partition) pauseReplication() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pause = true
}

// getSubject returns the NATS subject the partition receives published
// messages on, derived from the namespace, stream name and partition ID.
func (p *partition) getSubject() string {
	// Derived from the stream name, not the stored subject, so streams from
	// before subjects became internal get their own subject too.
	return p.srv.partitionSubject(p.Stream, p.Id)
}

// toCommitLogMessage converts a message received on the partition's subject to
// a commit log message. Only Liftbridge publish envelopes addressed to this
// stream partition are accepted: anything else (not an envelope, or for
// another stream or partition) returns nil and is dropped.
func (p *partition) toCommitLogMessage(msg *nats.Msg, leaderEpoch uint64) *commitlog.Message {
	published, err := proto.UnmarshalPublish(msg.Data)
	if err != nil || published.Stream != p.Stream || published.Partition != p.Id {
		// Rate-limited. Only Liftbridge nodes reach this subject, so this
		// means a bug or a node of another version (not supported; such a
		// node mostly causes timeouts that never get here).
		now := time.Now().UnixNano()
		if last := p.lastDropWarn.Load(); now-last > int64(time.Minute) &&
			p.lastDropWarn.CompareAndSwap(last, now) {
			p.srv.logger.Warnf("Dropping messages received for partition %s that aren't "+
				"publishes to it (is a node running another Liftbridge version?)", p)
		}
		return nil
	}
	m := &commitlog.Message{
		MagicByte:     1,
		Timestamp:     timestamp(),
		LeaderEpoch:   leaderEpoch,
		Key:           published.Key,
		Value:         published.Value,
		Headers:       make(map[string][]byte, len(published.Headers)),
		AckInbox:      published.AckInbox,
		CorrelationID: published.CorrelationId,
		AckPolicy:     client.AckPolicy(published.AckPolicy),
		Offset:        published.ExpectedOffset,
	}
	for key, value := range published.Headers {
		m.Headers[key] = value
	}
	return m
}

// computeTick calculates a generic amount of time a loop should sleep before
// performing an action. This is adjusted based on how much time has elapsed
// since an arbitrary event.
func computeTick(timeElapsed, maxSleep time.Duration) time.Duration {
	tick := maxSleep - timeElapsed
	if tick < 0 {
		tick = maxSleep
	}
	return tick
}

// min returns the minimum int64 contained in the slice.
func min(v []int64) (m int64) {
	if len(v) > 0 {
		m = v[0]
	}
	for i := 1; i < len(v); i++ {
		if v[i] < m {
			m = v[i]
		}
	}
	return
}

// handoffCandidate returns the ISR member (other than this leader) best suited
// to take over the leadership when this server shuts down: one its replicator
// heard from recently, with the highest offset reported in this term, at or
// past the HW. It returns "" if there's none, and the leader epoch.
func (p *partition) handoffCandidate() (string, uint64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if !p.isLeading {
		return "", 0
	}
	var (
		self       = p.srv.config.Clustering.ServerID
		hw         = p.log.HighWatermark()
		recent     = p.srv.config.Clustering.ReplicaMaxIdleWait + time.Second
		best       string
		bestOffset int64 = -1
	)
	for id, rep := range p.isr {
		if id == self {
			continue
		}
		r, ok := p.replicators[id]
		if !ok || !r.fetchedRecently(recent) {
			continue
		}
		offset := rep.getLatestOffset()
		if offset < hw || (best != "" && offset <= bestOffset) {
			continue
		}
		best, bestOffset = id, offset
	}
	return best, p.LeaderEpoch
}

// subscribePublishes subscribes to the partition's NATS subject, passing
// publishes to recvChan for the processing loop. The send is bounded by stop:
// once the processing loop has exited nobody receives, and a blocked send
// would block NATS dispatch forever.
func (p *partition) subscribePublishes(recvChan chan *nats.Msg, stop chan struct{}) (*nats.Subscription, error) {
	sub, err := p.srv.nc.Subscribe(p.getSubject(), func(m *nats.Msg) {
		select {
		case recvChan <- m:
		case <-stop:
		}
	})
	if err != nil {
		return nil, err
	}
	sub.SetPendingLimits(-1, -1)
	return sub, nil
}

// drainForHandoff stops taking publishes for the partition in the given leader
// epoch and waits, until ctx is done, for those already received to be
// appended and committed, so that handing off the leadership loses as few
// messages as possible. It returns false if this server no longer leads the
// partition in that epoch.
func (p *partition) drainForHandoff(ctx context.Context, epoch uint64) bool {
	p.mu.Lock()
	if !p.isLeading || p.LeaderEpoch != epoch {
		p.mu.Unlock()
		return false
	}
	sub := p.sub
	p.sub = nil
	recvChan := p.recvChan
	p.mu.Unlock()

	// Drain rather than unsubscribe: publishes NATS already received for the
	// subscription are still delivered to the processing loop.
	if sub != nil {
		if err := sub.Drain(); err != nil {
			p.srv.logger.Warnf("Failed to stop taking publishes for partition %s: %v", p, err)
		}
		for sub.IsValid() && ctx.Err() == nil {
			time.Sleep(5 * time.Millisecond)
		}
	}

	// Wait for the received publishes to be appended (the buffer is empty
	// and the log end stays put for longer than a batch can be held), then
	// for them to be committed.
	var (
		stable      = 100*time.Millisecond + p.srv.config.BatchMaxTime
		lastEnd     = p.log.NewestOffset()
		stableSince = time.Now()
	)
	for {
		end := p.log.NewestOffset()
		if end != lastEnd || len(recvChan) > 0 {
			lastEnd, stableSince = end, time.Now()
		}
		if time.Since(stableSince) >= stable && p.log.HighWatermark() >= end {
			return true
		}
		select {
		case <-ctx.Done():
			return true
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// resumePublishes takes publishes for the partition again after a drain whose
// leadership handoff failed, if this server still leads it in the given
// epoch.
func (p *partition) resumePublishes(epoch uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isLeading || p.LeaderEpoch != epoch || p.sub != nil || p.closing {
		return
	}
	sub, err := p.subscribePublishes(p.recvChan, p.stopLeader)
	if err != nil {
		p.srv.logger.Errorf("Failed to take publishes again for partition %s: %v", p, err)
		return
	}
	p.sub = sub
}

// stopFollowingForShutdown stops following the partition's leader, so this
// server, shutting down, doesn't fetch again after leaving the ISR (the leader
// would add it back, then wait for it).
func (p *partition) stopFollowingForShutdown() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isFollowing || p.closing {
		return
	}
	if err := p.stopFollowing(); err != nil {
		p.srv.logger.Warnf("Failed to stop following partition %s: %v", p, err)
	}
}

// pendingExpand is a replica whose addition to the ISR this leader requested,
// naming the partition epoch it expects; it counts in the commit minimum until
// it's added here or that epoch has passed.
type pendingExpand struct {
	expectedEpoch uint64
	replicator    *replicator
}

// markPendingExpand records that the replicator's replica is about to be
// proposed for the ISR and returns the partition epoch the request must name.
// The replica must be in sync now: it fetched since leaving the ISR, reporting
// every committed message. If it's already pending, it returns that epoch (to
// propose again) and isNew false. It returns ok false if the replica can't be
// proposed.
//
// A restarted leader never continues its epoch (see mustFence), so an
// addition it proposed before restarting can't apply while it leads.
func (p *partition) markPendingExpand(r *replicator, inSync bool) (epoch uint64, isNew, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isLeading || p.replicators[r.replica] != r || p.Epoch == 0 {
		return 0, false, false
	}
	if _, inISR := p.isr[r.replica]; inISR {
		return 0, false, false
	}
	if pe, ok := p.pendingISR[r.replica]; ok {
		return pe.expectedEpoch, false, true
	}
	fetched, last := r.lastReport()
	if !inSync || !fetched || last < p.log.HighWatermark() {
		return 0, false, false
	}
	p.pendingISR[r.replica] = &pendingExpand{expectedEpoch: p.Epoch, replicator: r}
	return p.Epoch, true, true
}

// mustFence reports whether this server may have led the partition in the
// given leader epoch before it started: leader epochs are the Raft indices of
// the entries that assigned them, so any epoch up to the local Raft log's last
// index at startup may have been. Leading it again would continue a term whose
// state (the log tail, pending ISR additions) may be gone. A snapshot installed
// at runtime raises the threshold to the epochs it has this server leading.
//
// A partition with no other replica has nobody to diverge from and an ISR that
// can't grow: it isn't fenced (becoming leader lowers its HW to its log end).
//
// A partition marked lost (see lostData) is always fenced, and the fence
// never acts on it: the server never leads it.
func (p *partition) mustFence(epoch uint64) bool {
	if len(p.replicas) <= 1 {
		return false
	}
	return p.lostData || epoch <= atomic.LoadUint64(&p.srv.startupRaftIndex)
}

// markLostData records that this server was the partition's only in-sync
// replica and lost its data (see lostData).
func (p *partition) markLostData() error {
	// Set first: even if writing the marker fails, this server must not
	// lead the partition (the marker is written again when it retries).
	p.mu.Lock()
	p.lostData = true
	p.mu.Unlock()
	if err := os.MkdirAll(p.dir, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(p.dir, lostDataMarker), nil, 0o644); err != nil {
		return err
	}
	return syncDirectory(p.dir)
}

// LostData reports whether the partition is marked lost (see lostData).
func (p *partition) LostData() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.lostData
}

// isFencing reports whether this server is fencing the epoch it leads the
// partition in (see mustFence).
func (p *partition) isFencing() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.Leader == p.srv.config.Clustering.ServerID && p.fencingEpoch == p.LeaderEpoch && !p.isLeading
}

// epochEnd returns the largest leader epoch in the partition's log at most the
// given one and its last offset, or false if the partition has no log here.
func (p *partition) epochEnd(epoch uint64) (uint64, int64, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.log == nil {
		return 0, 0, false
	}
	e, end := p.log.LastOffsetForLeaderEpoch(epoch)
	return e, end, true
}
