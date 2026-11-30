package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/liftbridge-io/liftbridge/server/commitlog"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"strings"
)

// replicationOverhead is the non-data size overhead of replication messages: 8
// bytes for the leader epoch and 8 bytes for the HW.
const replicationOverhead = 16

// replicationRequest wraps a ReplicationRequest protobuf and a NATS subject
// where responses should be sent.
type replicationRequest struct {
	*proto.ReplicationRequest
	request  *nats.Msg
	received time.Time
}

// replicator handles replication requests from a particular replica and tracks
// its health. Requests are received on the requests channel and a long-running
// loop processes them and sends responses. If the replica does not catch up to
// the leader's log in maxLagTime, it's removed from the ISR until it catches
// back up.
type replicator struct {
	partition    *partition
	replica      string
	maxLagTime   time.Duration
	lastCaughtUp time.Time
	lastSeen     time.Time
	requests     chan replicationRequest
	mu           sync.RWMutex
	leader       string
	epoch        uint64
	headersBuf   [28]byte                                // scratch buffer for reading message headers
	fetched      bool                                    // The replica sent a request in this leader term since it last left the ISR (lastSeen starts at the term's start, so this is what shows it's alive)
	lastOffset   int64                                   // Latest offset the replica reported (assigned, not max'd: it bounds what the replica has)
	proposeNow   chan struct{}                           // Re-propose a pending ISR addition without waiting for the next tick
	expand       func(*proto.ExpandISROp) *status.Status // Proposes an ISR addition (replaced in tests)
	writer       replicationProtocolWriter
	waiter       <-chan struct{} // Registered at a caught-up request, cleared once new data is written
	sentHW       int64           // HW in the last response sent to the replica
}

func newReplicator(epoch uint64, replica string, p *partition) *replicator {
	return &replicator{
		epoch:      epoch,
		replica:    replica,
		partition:  p,
		requests:   make(chan replicationRequest, 1),
		maxLagTime: p.srv.config.Clustering.ReplicaMaxLagTime,
		leader:     p.srv.config.Clustering.ServerID,
		proposeNow: make(chan struct{}, 1),
		expand: func(req *proto.ExpandISROp) *status.Status {
			return p.srv.metadata.ExpandISR(context.Background(), req)
		},
		sentHW: -1,
	}
}

// hwAdvanced is called by the commit loop on each round with the HW. It
// reports whether the replica must be woken to learn it: it's idle (caught up
// at its last request, so it would otherwise only fetch after its idle wait)
// and its last response had a lower HW. Caught-up requests are answered right
// away, usually before the commit loop advanced the HW for the offset they
// reported, so without this the replica (and reads from it) lag behind the
// leader's HW for up to its idle wait.
//
// No wake-up is lost: caughtUp registers the waiter before the response reads
// the HW, and the commit loop sets the HW before calling this, so either this
// sees the waiter and a lower sentHW, or the response carries the new HW.
func (r *replicator) hwAdvanced(hw int64) bool {
	r.mu.RLock()
	idleBehind := r.waiter != nil && r.sentHW < hw
	r.mu.RUnlock()
	if !idleBehind {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.waiter == nil || r.sentHW >= hw {
		return false
	}
	// Don't wake it again for this HW (best effort, as for new data: a
	// dropped notification falls back to the idle wait).
	r.sentHW = hw
	return true
}

// setSentHW records the HW of a response sent to the replica.
func (r *replicator) setSentHW(hw int64) {
	r.mu.Lock()
	r.sentHW = hw
	r.mu.Unlock()
}

// start a long-running replication loop for the given leader epoch until the
// stop channel is closed. This loop will receive messages from the requests
// channel, update the replica last-seen timestamp and latest offset, and send
// a batch of messages starting at the requested offset, if there are any
// available. The response will also include the leader epoch and HW. If the
// replica doesn't send a request or catch up to the leader's log in
// maxLagTime, it will be removed from the ISR until it catches back up.
func (r *replicator) start(stop <-chan struct{}) {
	r.mu.Lock()
	now := time.Now()
	r.lastSeen = now
	r.lastCaughtUp = now
	r.writer = newReplicationProtocolWriter(r, stop)
	r.mu.Unlock()

	// Start a goroutine to track the replica's health.
	r.partition.srv.startGoroutine(func() { r.tick(stop) })

	var req replicationRequest
	for {
		select {
		case <-stop:
			return
		case req = <-r.requests:
		}

		// A follower can't have more than this leader's log: an offset past
		// its end means the follower hasn't reconciled with this leader (its
		// log diverges). Don't count it.
		if req.Offset > r.partition.log.NewestOffset() {
			req.Offset = -1
		}
		r.mu.Lock()
		r.lastSeen = req.received
		r.fetched = true
		r.lastOffset = req.Offset
		r.mu.Unlock()

		// Update the ISR replica's latest offset for the partition (or, if
		// its addition to the ISR is pending, wake the commit loop). This is
		// used by the leader to know when to commit messages.
		r.partition.updateISRLatestOffset(r.replica, req.Offset)

		var (
			latest   = r.partition.log.NewestOffset()
			earliest = r.partition.log.OldestOffset()
		)

		// Check if we're caught up.
		if req.Offset >= latest {
			r.caughtUp(stop, latest, req)
			continue
		}

		// Create a log reader starting at the requested offset. Wrap this in
		// an anonymous function to avoid leaking the deferred context cancel.
		func() {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			reader, err := r.partition.log.NewReader(req.Offset+1, true)
			if err != nil {
				r.partition.srv.logger.Errorf(
					"Failed to create replication reader for partition %s "+
						"and replica %s (requested offset %d, earliest %d, latest %d): %v",
					r.partition, r.replica, req.Offset+1, earliest, latest, err)
				// Send a response to short-circuit request timeout.
				if err := r.sendHW(req.request); err != nil {
					r.partition.srv.logger.Errorf("Failed to send HW for partition %s to replica %s: %v",
						r.partition, req.ReplicaID, err)
				}
				return
			}

			// Send a batch of messages to the replica.
			if err := r.replicate(ctx, reader, req.request, req.Offset); err != nil {
				// Send a response to short-circuit request timeout.
				if err := r.sendHW(req.request); err != nil {
					r.partition.srv.logger.Errorf("Failed to send HW for partition %s to replica %s: %v",
						r.partition, req.ReplicaID, err)
				}
				return
			}
		}()
	}
}

func (r *replicator) request(req replicationRequest) {
	select {
	case r.requests <- req:
	default:
		r.partition.srv.logger.Warnf("Dropped replication request for partition %s from replica %s",
			r.partition, req.ReplicaID)
	}
}

// tick is a long-running call that checks to see if the follower hasn't sent
// any replication requests or hasn't consumed up to the leader's log end
// offset for the lag-time duration. If this is the case, the follower is
// removed from the ISR until it catches back up.
func (r *replicator) tick(stop <-chan struct{}) {
	timer := time.NewTimer(r.maxLagTime)
	defer timer.Stop()
	for {
		select {
		case <-stop:
			return
		case <-timer.C:
		case <-r.proposeNow:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		r.mu.RLock()
		var (
			now                 = time.Now()
			lastSeenElapsed     = now.Sub(r.lastSeen)
			lastCaughtUpElapsed = now.Sub(r.lastCaughtUp)
		)
		r.mu.RUnlock()
		outOfSync := lastSeenElapsed > r.maxLagTime || lastCaughtUpElapsed > r.maxLagTime
		if outOfSync && r.partition.inISR(r.replica) {
			// Follower has not sent a request or has not caught up in
			// maxLagTime, so remove it from the ISR.
			r.partition.srv.logger.Errorf("Replica %s for partition %s exceeded max lag time "+
				"(last seen: %s, last caught up: %s), removing from ISR",
				r.replica, r.partition, lastSeenElapsed, lastCaughtUpElapsed)

			r.shrinkISR()
		} else if !r.partition.inISR(r.replica) {
			r.proposeExpand(!outOfSync)
		}

		timer.Reset(computeTick(lastCaughtUpElapsed, r.maxLagTime))
	}
}

// shrinkISR sends a ShrinkISR request to the controller to remove the replica
// from the ISR.
func (r *replicator) shrinkISR() {
	req := &proto.ShrinkISROp{
		Stream:          r.partition.Stream,
		Partition:       r.partition.Id,
		ReplicaToRemove: r.replica,
		Leader:          r.leader,
		LeaderEpoch:     r.epoch,
	}
	if err := r.partition.srv.metadata.ShrinkISR(context.Background(), req); err != nil {
		r.partition.srv.logger.Errorf(
			"Failed to remove replica %s for partition %s from ISR: %v",
			r.replica, r.partition, err.Err())
	}
}

// expandISR sends an ExpandISR request to the controller to add the replica to
// the ISR.
// proposeExpand proposes adding the replica back into the ISR if it caught up
// (inSync), or again while its addition is pending, until it's added or can't
// be anymore.
func (r *replicator) proposeExpand(inSync bool) {
	epoch, isNew, ok := r.partition.markPendingExpand(r, inSync)
	if !ok {
		return
	}
	if isNew {
		r.partition.srv.logger.Infof("Replica %s for partition %s caught back up with leader, "+
			"rejoining ISR", r.replica, r.partition)
	}
	r.expandISR(epoch)
}

func (r *replicator) expandISR(expectedEpoch uint64) {
	req := &proto.ExpandISROp{
		Stream:        r.partition.Stream,
		Partition:     r.partition.Id,
		ReplicaToAdd:  r.replica,
		Leader:        r.leader,
		LeaderEpoch:   r.epoch,
		ExpectedEpoch: expectedEpoch,
	}
	r.mu.RLock()
	expand := r.expand
	r.mu.RUnlock()
	st := expand(req)
	if st == nil {
		return
	}
	if st.Code() == codes.FailedPrecondition {
		// Expected while the local state catches up (already added, epoch
		// moved): proposed again on the next tick while still pending.
		r.partition.srv.logger.Debugf("Not adding replica %s for partition %s to ISR: %s",
			r.replica, r.partition, st.Message())
		if strings.Contains(st.Message(), "changed since the request") && r.partition.GetEpoch() == expectedEpoch {
			// The metadata leader sees another epoch than this server, which
			// applied the same log: the metadata diverged.
			r.partition.srv.logger.Errorf("Partition %s epoch %d differs from the metadata leader's: %s",
				r.partition, expectedEpoch, st.Message())
		}
		return
	}
	r.partition.srv.logger.Errorf("Failed to add replica %s for partition %s to ISR: %s",
		r.replica, r.partition, st.Message())
}

// signalPropose asks the replicator's tick to re-propose a pending ISR
// addition now.
func (r *replicator) signalPropose() {
	select {
	case r.proposeNow <- struct{}{}:
	default:
	}
}

// replicate sends a batch of messages to the given NATS inbox along with the
// leader epoch and HW.
func (r *replicator) replicate(
	ctx context.Context, reader *commitlog.Reader, request *nats.Msg, offset int64) error {

	var (
		newestOffset = r.partition.log.NewestOffset()
		message      commitlog.SerializedMessage
		err          error
	)
	for offset < newestOffset && int64(r.writer.Len()) < r.partition.srv.config.Clustering.ReplicationMaxBytes {
		message, offset, _, _, err = reader.ReadMessage(ctx, r.headersBuf[:])
		if err != nil {
			r.partition.srv.logger.Errorf("Failed to read message while replicating: %v", err)
			return err
		}

		// Check if this message will put us over the batch size limit. If it
		// does, flush the batch now.
		batchSize := int64(len(message)) + int64(len(r.headersBuf)) + int64(r.writer.Len())
		if batchSize > r.partition.srv.config.Clustering.ReplicationMaxBytes {
			break
		}

		// Write the message to the buffer.
		if err := r.writer.Write(offset, r.headersBuf[:], message); err != nil {
			r.partition.srv.logger.Errorf("Failed to write message to buffer while replicating: %v", err)
			return err
		}
	}

	// Flush the batch.
	if err := r.writer.Flush(request.Respond); err != nil {
		r.partition.srv.logger.Errorf("Failed to flush buffer while replicating: %v", err)
		return err
	}
	return nil
}

// lastReport returns whether the replica fetched since it last left the ISR
// (or since the term started) and the offset it last reported.
func (r *replicator) lastReport() (bool, int64) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.fetched, r.lastOffset
}

// removedFromISR records that the replica left the ISR: it must fetch again
// before it can rejoin.
func (r *replicator) removedFromISR() {
	r.mu.Lock()
	r.fetched = false
	r.mu.Unlock()
}

// fetchedRecently reports whether the replica sent a request in this leader
// term within the given time.
func (r *replicator) fetchedRecently(within time.Duration) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.fetched && time.Since(r.lastSeen) <= within
}

// caughtUp is called when the follower has caught up with the leader's log.
// This will register a data waiter on the log so that the leader can notify
// the follower when new data is available to replicate.
func (r *replicator) caughtUp(stop <-chan struct{}, leo int64, req replicationRequest) {
	r.mu.Lock()
	r.lastCaughtUp = req.received
	waiter := r.waiter
	if waiter == nil {
		// Register a waiter to be notified when new messages are written after
		// the current log end offset to preempt an idle follower.
		waiter = r.partition.log.NotifyLEO(r, leo)
		r.partition.srv.startGoroutine(func() {
			select {
			case <-waiter:
				r.mu.Lock()
				r.waiter = nil
				r.mu.Unlock()
				r.partition.sendPartitionNotification(req.ReplicaID)
			case <-stop:
			}
		})
		r.waiter = waiter
	}
	r.mu.Unlock()

	if err := r.sendHW(req.request); err != nil {
		r.partition.srv.logger.Errorf("Failed to send HW for partition %s to replica %s: %v",
			r.partition, req.ReplicaID, err)
	}
}

// sendHW sends the leader epoch and HW to the given NATS inbox.
func (r *replicator) sendHW(request *nats.Msg) error {
	r.writer.Reset()
	return r.writer.Flush(request.Respond)
}

type replicationProtocolWriter interface {
	Write(offset int64, headers, message []byte) error
	Flush(func(data []byte) error) error
	Len() int
	Reset()
}

type protocolWriter struct {
	*replicator
	buf        *bytes.Buffer
	log        commitlog.CommitLog
	lastOffset int64
	dataPos    int
	stop       <-chan struct{}
}

func newReplicationProtocolWriter(r *replicator, stop <-chan struct{}) replicationProtocolWriter {
	w := &protocolWriter{
		replicator: r,
		buf:        new(bytes.Buffer),
		log:        r.partition.log,
		stop:       stop,
	}
	w.Reset()
	return w
}

func (w *protocolWriter) Write(offset int64, headers, message []byte) error {
	if _, err := w.buf.Write(headers); err != nil {
		return err
	}
	if _, err := w.buf.Write(message); err != nil {
		return err
	}
	w.lastOffset = offset
	return nil
}

func (w *protocolWriter) Flush(write func([]byte) error) error {
	data := w.buf.Bytes()
	// Replace the HW, and record exactly the value sent (see hwAdvanced).
	hw := w.log.HighWatermark()
	proto.Encoding.PutUint64(data[w.dataPos+8:], uint64(hw))

	if err := write(data); err != nil {
		w.Reset()
		return err
	}
	w.replicator.setSentHW(hw)

	w.Reset()
	return nil
}

func (w *protocolWriter) Len() int {
	return w.buf.Len()
}

func (w *protocolWriter) Reset() {
	w.buf.Reset()
	w.lastOffset = -1

	// Write envelope header.
	w.dataPos = proto.WriteReplicationResponseHeader(w.buf)

	// Write the leader epoch.
	binary.Write(w.buf, proto.Encoding, w.replicator.epoch)
	// Reserve space for the HW. This will be replaced with the HW at the time
	// of flush.
	binary.Write(w.buf, proto.Encoding, int64(0))
}
