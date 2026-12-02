package server

import (
	"encoding/binary"
	"fmt"
	"io"

	"github.com/hashicorp/raft"
	"github.com/pkg/errors"

	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// recoverLatestCommittedFSMLog returns the last committed Raft FSM log entry.
// It returns nil if there are no entries in the Raft log.
func (s *Server) recoverLatestCommittedFSMLog(applyIndex uint64) (*raft.Log, error) {
	raftNode := s.getRaft()
	if raftNode == nil {
		return nil, nil // Stopped before Raft was published
	}
	var (
		commitIndex     = raftNode.getCommitIndex()
		firstIndex, err = raftNode.store.FirstIndex()
	)
	if err != nil {
		return nil, err
	}
	if firstIndex == 0 {
		// No entries.
		return nil, nil
	}
	log := &raft.Log{}
	for i := commitIndex; i >= firstIndex; i-- {
		if i == applyIndex && applyIndex == commitIndex {
			// We are committing the first FSM log.
			return nil, nil
		}
		if err := raftNode.store.GetLog(i, log); err != nil {
			return nil, err
		}
		if log.Type == raft.LogCommand {
			return log, nil
		}
	}
	return nil, nil
}

// Apply applies a Raft log entry to the controller FSM. This is invoked by
// Raft once a log entry is committed. It returns a value which will be made
// available on the ApplyFuture returned by Raft.Apply if that method was
// called on the same Raft node as the FSM.
//
// Note that, on restart, this can be called for entries that have already been
// committed to Raft as part of the recovery process. As such, this should be
// an idempotent call.
func (s *Server) Apply(l *raft.Log) interface{} {
	s.fsmMu.Lock()
	defer s.fsmMu.Unlock()
	r := &s.recovery

	// A server that started without metadata to replay recovers up to the
	// latest committed entry seen now: nothing was applied before, so those
	// entries are only replayed recovered to avoid starting streams in
	// intermediate states. A server with metadata replays every entry it had
	// (see prepareRecovery).
	//
	// During recovery, recovered streams and groups are not started until
	// recovery finishes, and deleted streams are only tombstoned, to avoid
	// deleting potentially valid stream data (e.g. a stream deleted,
	// recreated and then published to). When recovery completes,
	// finishRecovery() starts them and deletes tombstoned streams.
	if r.firstApply && r.joinHold {
		// Joined without state: replay until past the join (see joinHold).
		r.firstApply = false
		r.active = true
		r.until = r.holdUntil()
	}
	if r.firstApply {
		r.firstApply = false
		lastCommittedLog, err := s.recoverLatestCommittedFSMLog(l.Index)
		// If this returns an error, something is very wrong.
		if err != nil {
			panic(err)
		}
		if lastCommittedLog != nil {
			r.active = true
			r.until = lastCommittedLog.Index
		}
	}
	if r.active && r.recorded && !r.isRecorded(l.Index, l.Term) {
		// Not an entry the server started with (they're done, or were
		// overwritten): it's new, so replay is over.
		if err := s.finishRecovery(r.applied); err != nil {
			s.logger.Errorf("Failed to finish metadata recovery, retrying: %v", err)
		}
	}
	recovered := r.active
	if recovered && !r.logging {
		s.logger.Debug("fsm: Replaying Raft log...")
		s.startedRecovery()
	}
	if recovered && l.Index >= r.until {
		// This is the last entry to replay: once applied, start recovered
		// streams and consumer groups and delete tombstoned streams.
		defer func() {
			if err := s.finishRecovery(l.Index); err != nil {
				s.logger.Errorf("Failed to finish metadata recovery, retrying: %v", err)
			}
		}()
	}
	if l.Index > r.applied {
		r.applied = l.Index
	}

	// Unmarshal the log data and apply the operation to the FSM.
	log := &proto.RaftLog{}
	if err := log.Unmarshal(l.Data); err != nil {
		panic(err)
	}
	value, err := s.apply(log, l.Index, recovered)
	if err != nil {
		// Stop shuts Raft down before tearing anything down, so an apply
		// error is never an artifact of shutdown. Continuing would leave this
		// node's state missing the entry (and a snapshot taken meanwhile would
		// persist that), so fail hard.
		panic(err)
	}
	s.activity.SignalCommit()

	// Send the Raft log entry to listeners.
	s.raftLogListenersMu.RLock()
	for _, listener := range s.raftLogListeners {
		listener.Receive(&RaftLog{l})
	}
	s.raftLogListenersMu.RUnlock()

	return value
}

// apply the given RaftLog to the FSM. This returns a value, if any, which
// should be made available on the ApplyFuture returned by Raft.Apply if that
// method was called on the same Raft node as the FSM. An error is returned if
// the operation could not be applied. The index parameter is the index of the
// entry in the Raft log. The recovered parameter indicates if this entry is
// being applied during the recovery process.
func (s *Server) apply(log *proto.RaftLog, index uint64, recovered bool) (interface{}, error) {
	switch log.Op {
	case proto.Op_CREATE_STREAM:
		// Make sure to set the leader epoch on the partitions.
		for _, partition := range log.CreateStreamOp.Stream.Partitions {
			partition.LeaderEpoch = index
			partition.Epoch = index
		}
		if err := s.applyCreateStream(log.CreateStreamOp.Stream, recovered, index); err != nil {
			return nil, err
		}
	case proto.Op_SHRINK_ISR:
		var (
			stream    = log.ShrinkISROp.Stream
			replica   = log.ShrinkISROp.ReplicaToRemove
			partition = log.ShrinkISROp.Partition
		)
		if skipped := s.checkISRChange(log.ShrinkISROp.Checked, stream, partition, log.ShrinkISROp.Leader,
			log.ShrinkISROp.LeaderEpoch, replica, false, 0, index, recovered); skipped != nil {
			return skipped, nil
		}
		if err := s.applyShrinkISR(stream, replica, partition, index, recovered); err != nil {
			return nil, err
		}
	case proto.Op_RESET_SERVER:
		id := log.ResetServerOp.ServerID
		changed, alone, err := s.metadata.applyResetServer(id, log.ResetServerOp.Nonce, index)
		if err != nil {
			return nil, err
		}
		s.entryWarnf(recovered, "fsm: Server %s rejoined without its data: removed it from the ISR "+
			"of %d partitions (moving the ones it led)", id, len(changed))
		for _, p := range alone {
			s.entryWarnf(recovered, "fsm: Server %s rejoined without its data and was the only ISR member "+
				"of partition %s: the partition has no in-sync replica", id, p)
		}
	case proto.Op_ADMIT_SERVER:
		op := log.AdmitServerOp
		if s.metadata.applyAdmitServer(op.ServerID, op.Nonce, index) {
			s.logger.Debugf("fsm: Admitted server %s", op.ServerID)
			// This server's own first admission: it had no data to lose,
			// even if the answer to its join is lost (see
			// voteFenceTransport).
			if op.ServerID == s.config.Clustering.ServerID && op.Nonce != "" && op.Nonce == s.joinNonce {
				s.markFresh()
			}
		}
	case proto.Op_CHANGE_LEADER:
		var (
			stream    = log.ChangeLeaderOp.Stream
			leader    = log.ChangeLeaderOp.Leader
			partition = log.ChangeLeaderOp.Partition
		)
		if skipped := s.checkLeaderChange(log.ChangeLeaderOp, index, recovered); skipped != nil {
			return skipped, nil
		}
		if err := s.applyChangePartitionLeader(stream, leader, partition, index); err != nil {
			return nil, err
		}
	case proto.Op_EXPAND_ISR:
		var (
			stream    = log.ExpandISROp.Stream
			replica   = log.ExpandISROp.ReplicaToAdd
			partition = log.ExpandISROp.Partition
		)
		if skipped := s.checkISRChange(log.ExpandISROp.Checked, stream, partition, log.ExpandISROp.Leader,
			log.ExpandISROp.LeaderEpoch, replica, true, log.ExpandISROp.ExpectedEpoch, index, recovered); skipped != nil {
			return skipped, nil
		}
		if err := s.applyExpandISR(stream, replica, partition, index); err != nil {
			return nil, err
		}
	case proto.Op_DELETE_STREAM:
		var (
			stream = log.DeleteStreamOp.Stream
		)
		if err := s.applyDeleteStream(stream, recovered, index); err != nil {
			return nil, err
		}
	case proto.Op_PAUSE_STREAM:
		var (
			stream     = log.PauseStreamOp.Stream
			partitions = log.PauseStreamOp.Partitions
			resumeAll  = log.PauseStreamOp.ResumeAll
		)
		if err := s.applyPauseStream(stream, partitions, resumeAll); err != nil {
			return nil, err
		}
		if log.PauseStreamOp.Fence {
			// An empty list pauses every partition.
			s.fencePartitions(stream, partitions, len(partitions) == 0, index)
		}
	case proto.Op_SET_STREAM_READONLY:
		var (
			stream     = log.SetStreamReadonlyOp.Stream
			partitions = log.SetStreamReadonlyOp.Partitions
			readonly   = log.SetStreamReadonlyOp.Readonly
		)
		if err := s.applySetStreamReadonly(stream, partitions, readonly); err != nil {
			return nil, err
		}
	case proto.Op_RESUME_STREAM:
		var (
			stream     = log.ResumeStreamOp.Stream
			partitions = log.ResumeStreamOp.Partitions
		)
		if err := s.applyResumeStream(stream, partitions, recovered); err != nil {
			return nil, err
		}
		if log.ResumeStreamOp.Fence {
			s.fencePartitions(stream, partitions, false, index)
		}
	case proto.Op_CREATE_CONSUMER_GROUP:
		var (
			group = log.CreateConsumerGroupOp.ConsumerGroup
		)
		if err := s.applyCreateConsumerGroup(group, recovered); err != nil {
			return nil, err
		}
	case proto.Op_JOIN_CONSUMER_GROUP:
		var (
			groupID    = log.JoinConsumerGroupOp.GroupId
			consumerID = log.JoinConsumerGroupOp.ConsumerId
			streams    = log.JoinConsumerGroupOp.Streams
		)
		if err := s.applyJoinConsumerGroup(groupID, consumerID, streams, index); err != nil {
			return nil, err
		}
	case proto.Op_LEAVE_CONSUMER_GROUP:
		var (
			groupID    = log.LeaveConsumerGroupOp.GroupId
			consumerID = log.LeaveConsumerGroupOp.ConsumerId
		)
		if err := s.applyLeaveConsumerGroup(groupID, consumerID, index); err != nil {
			return nil, err
		}
	case proto.Op_CHANGE_CONSUMER_GROUP_COORDINATOR:
		var (
			groupID     = log.ChangeConsumerGroupCoordinatorOp.GroupId
			coordinator = log.ChangeConsumerGroupCoordinatorOp.Coordinator
		)
		if err := s.applyChangeConsumerGroupCoordinator(groupID, coordinator, index); err != nil {
			return nil, err
		}
	case proto.Op_PUBLISH_ACTIVITY:
		s.activity.SetLastPublishedRaftIndex(log.PublishActivityOp.RaftIndex)
	default:
		return nil, fmt.Errorf("Unknown Raft operation: %s", log.Op)
	}
	return nil, nil
}

// startedRecovery should be called when the FSM has started replaying any
// unapplied log entries.
func (s *Server) startedRecovery() {
	s.recovery.logging = true
	if s.config.LogRecovery {
		// If LogRecovery is enabled, prefix recovery logs with "-->" so they
		// are visually distinct.
		s.logger.Prefix("--> ")
	} else {
		// If LogRecovery is disabled, suppress debug and info output while
		// replaying the Raft log; warnings and errors (e.g. from recovering
		// commit logs after an unclean shutdown) still get through.
		s.logger.Quiet(true)
	}
}

// stoppedRecoveryLogging undoes startedRecovery's logging changes.
func (s *Server) stoppedRecoveryLogging() {
	s.recovery.logging = false
	if s.config.LogRecovery {
		// If LogRecovery is enabled, clear the logging prefix.
		s.logger.Prefix("")
	} else {
		// If LogRecovery is disabled, restore the previous log level.
		s.logger.Quiet(false)
	}
}

// finishedRecovery deletes tombstoned streams, makes stream data on disk match
// the metadata if reconcile is set (see reconcileStreamData), and starts
// recovered partitions and consumer groups. A failure doesn't stop the rest;
// the first error is returned (calling it again retries what's left).
func (s *Server) finishedRecovery(epoch uint64, reconcile bool) (int, int, error) {
	var firstErr error
	for _, stream := range s.metadata.GetStreams() {
		if stream.IsTombstoned() {
			if err := s.metadata.RemoveTombstonedStream(stream, epoch); err != nil && firstErr == nil {
				firstErr = errors.Wrap(err, "failed to delete tombstoned stream")
			}
		}
	}
	if reconcile && firstErr == nil {
		if err := s.reconcileStreamData(); err != nil {
			firstErr = err
		}
	}
	recoveredStreams := make(map[string]struct{})
	for _, stream := range s.metadata.GetStreams() {
		if stream.IsTombstoned() {
			continue
		}
		for _, partition := range stream.GetPartitions() {
			recovered, err := partition.StartRecovered()
			if err != nil {
				if firstErr == nil {
					firstErr = errors.Wrapf(err, "failed to start partition %s", partition)
				}
				continue
			}
			if recovered {
				recoveredStreams[stream.GetName()] = struct{}{}
			}
		}
	}
	recoveredGroups := 0
	for _, group := range s.metadata.GetConsumerGroups() {
		if group.StartRecovered() {
			recoveredGroups++
		}
	}
	return len(recoveredStreams), recoveredGroups, firstErr
}

// fsmSnapshot is returned by an FSM in response to a Snapshot. It must be safe
// to invoke fsmSnapshot methods with concurrent calls to Apply.
type fsmSnapshot struct {
	*proto.MetadataSnapshot
}

// Persist should dump all necessary state to the WriteCloser sink and call
// sink.Close() when finished or call sink.Cancel() on error.
func (f *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	err := func() error {
		// Encode data.
		b, err := f.Marshal()
		if err != nil {
			return err
		}

		// Write size and data to sink.
		sizeBuf := make([]byte, 4)
		binary.BigEndian.PutUint32(sizeBuf, uint32(len(b)))
		if _, err := sink.Write(sizeBuf); err != nil {
			return err
		}
		if _, err := sink.Write(b); err != nil {
			return err
		}

		// Close the sink.
		return sink.Close()
	}()

	if err != nil {
		sink.Cancel()
	}

	return err
}

// Release is invoked when we are finished with the snapshot.
func (f *fsmSnapshot) Release() {}

// Snapshot is used to support log compaction. This call should return an
// FSMSnapshot which can be used to save a point-in-time snapshot of the FSM.
// Apply and Snapshot are not called in multiple threads, but Apply will be
// called concurrently with Persist. This means the FSM should be implemented
// in a fashion that allows for concurrent updates while a snapshot is
// happening.
func (s *Server) Snapshot() (raft.FSMSnapshot, error) {
	s.fsmMu.Lock()
	defer s.fsmMu.Unlock()
	if s.recovery.active {
		// Mid-replay metadata isn't settled (deletions are pending, so
		// their effects, e.g. on consumer groups, are missing): Raft
		// retries later.
		return nil, errors.New("metadata recovery in progress")
	}
	var (
		streams      = s.metadata.GetStreams()
		groups       = s.metadata.GetConsumerGroups()
		protoStreams = make([]*proto.Stream, 0, len(streams))
		protoGroups  = make([]*proto.ConsumerGroup, len(groups))
	)
	for _, stream := range streams {
		if stream.IsTombstoned() {
			// Deleted by a replayed entry (deletion waits for recovery to
			// finish): it isn't part of the metadata.
			continue
		}
		var (
			partitions  = stream.GetPartitions()
			protoStream = &proto.Stream{
				Name:       stream.GetName(),
				Subject:    stream.GetSubject(),
				Config:     stream.GetConfig(),
				Partitions: make([]*proto.Partition, len(partitions)),
			}
		)
		creationTime := stream.GetCreationTime()
		if !creationTime.IsZero() {
			protoStream.CreationTimestamp = creationTime.UnixNano()
		}
		for j, partition := range partitions {
			// Copy: the snapshot is persisted on another goroutine while
			// later entries are applied (Snapshot itself runs between
			// applies, so the copy is consistent with one log index).
			protoStream.Partitions[j] = partition.snapshotProto()
		}
		protoStreams = append(protoStreams, protoStream)
	}
	for i, group := range groups {
		coordinator, epoch := group.GetCoordinator()
		members := group.GetMembers()
		protoMembers := make([]*proto.Consumer, 0, len(members))
		for member, streams := range members {
			protoMembers = append(protoMembers, &proto.Consumer{
				Id:      member,
				Streams: streams,
			})
		}
		protoGroups[i] = &proto.ConsumerGroup{
			Id:          group.GetID(),
			Coordinator: coordinator,
			Epoch:       epoch,
			Members:     protoMembers,
		}
	}
	return &fsmSnapshot{&proto.MetadataSnapshot{
		Streams:  protoStreams,
		Groups:   protoGroups,
		Admitted: s.metadata.admittedServers(),
	}}, nil
}

// Restore is used to restore an FSM from a snapshot. It is not called
// concurrently with any other command. The FSM must discard all previous
// state.
func (s *Server) Restore(snapshot io.ReadCloser) error {
	// Raft doesn't restore snapshots at startup (prepareRecovery does), so
	// this is the metadata leader sending one at runtime.
	defer snapshot.Close()
	snap, err := readSnapshot(snapshot)
	if err != nil {
		return err
	}
	s.fsmMu.Lock()
	defer s.fsmMu.Unlock()
	return s.installSnapshot(snap)
}

// applyCreateStream adds the given stream and its partitions to the metadata
// store. If the stream is being recovered, its partitions will not be started
// until after the recovery process completes. If it is not being recovered,
// the partitions will be started as a leader or follower if applicable. An
// error is returned if the stream or any of its partitions already exist.
func (s *Server) applyCreateStream(protoStream *proto.Stream, recovered bool, epoch uint64) error {
	// QUESTION: If this broker is not a replica for the stream, can we just
	// store a "lightweight" representation of the stream (i.e. the protobuf)
	// for recovery purposes? There is no need to initialize a commit log for
	// it.

	stream, err := s.metadata.AddStream(protoStream, recovered, epoch)
	if err != nil {
		return errors.Wrap(err, "failed to add stream to metadata store")
	}
	s.logger.Debugf("fsm: Created stream %s", stream)
	return nil
}

// checkISRChange re-checks an ISR shrink or expand entry when it's applied,
// if it was written with checked set: the state may have changed after its
// precondition ran. Every server applies the same entries in the same order,
// so they all skip the same ones. Entries from earlier versions (checked
// unset) and entries already applied are not checked, so replaying a log or
// restoring a snapshot gives the same state as before. It returns a non-nil
// result if the entry must be skipped.
func (s *Server) checkISRChange(checked bool, stream string, partitionID int32, leader string,
	leaderEpoch uint64, replica string, add bool, expectedEpoch, index uint64, recovered bool) *opSkipped {

	if !checked {
		return nil
	}
	p := s.metadata.GetPartition(stream, partitionID)
	if p == nil {
		// Deleted after the precondition ran. Applying would fail (and
		// panic) on every server.
		s.entryWarnf(recovered, "fsm: Skipping ISR change for partition [stream=%s, partition=%d]: no such partition",
			stream, partitionID)
		return &opSkipped{reason: "no such partition"}
	}
	if p.GetEpoch() >= index {
		return nil
	}
	if problem := isrChangeProblem(p, leader, leaderEpoch, replica, add, expectedEpoch); problem != "" {
		s.entryWarnf(recovered, "fsm: Skipping ISR change for partition [stream=%s, partition=%d]: %s",
			stream, partitionID, problem)
		return &opSkipped{reason: problem}
	}
	return nil
}

// checkLeaderChange re-checks a leader change entry when it's applied, if it
// was written with the leader it replaces (see checkISRChange).
func (s *Server) checkLeaderChange(op *proto.ChangeLeaderOp, index uint64, recovered bool) *opSkipped {
	if op.ExpectedLeaderEpoch == 0 {
		return nil
	}
	p := s.metadata.GetPartition(op.Stream, op.Partition)
	if p == nil {
		s.entryWarnf(recovered, "fsm: Skipping leader change for partition [stream=%s, partition=%d]: no such partition",
			op.Stream, op.Partition)
		return &opSkipped{reason: "no such partition"}
	}
	if p.GetEpoch() >= index {
		return nil
	}
	if problem := leaderChangeProblem(p, op.ExpectedLeader, op.ExpectedLeaderEpoch, op.Leader); problem != "" {
		s.entryWarnf(recovered, "fsm: Skipping leader change for partition [stream=%s, partition=%d]: %s",
			op.Stream, op.Partition, problem)
		return &opSkipped{reason: problem}
	}
	return nil
}

// applyShrinkISR removes the given replica from the partition and updates the
// partition epoch. If the partition epoch is greater than or equal to the
// specified epoch, this does nothing.
func (s *Server) applyShrinkISR(stream, replica string, partitionID int32, epoch uint64, recovered bool) error {
	if err := s.metadata.RemoveFromISR(stream, replica, partitionID, epoch); err != nil {
		return errors.Wrap(err, "failed to shrink ISR")
	}

	s.entryWarnf(recovered, "fsm: Removed replica %s from ISR for partition [stream=%s, partition=%d]",
		replica, stream, partitionID)
	return nil
}

// entryWarnf logs a warning about applying a Raft entry, at debug level if the
// entry is replayed and recovery logging is off (replaying the log would
// otherwise print its history as current events).
func (s *Server) entryWarnf(recovered bool, format string, v ...interface{}) {
	if recovered && !s.config.LogRecovery {
		s.logger.Debugf(format, v...)
		return
	}
	s.logger.Warnf(format, v...)
}

// applyExpandISR adds the given replica to the partition and updates the
// partition epoch. If the partition epoch is greater than or equal to the
// specified epoch, this does nothing.
func (s *Server) applyExpandISR(stream, replica string, partitionID int32, epoch uint64) error {
	if err := s.metadata.AddToISR(stream, replica, partitionID, epoch); err != nil {
		return errors.Wrap(err, "failed to expand ISR")
	}

	s.logger.Infof("fsm: Added replica %s to ISR for partition [stream=%s, partition=%d]",
		replica, stream, partitionID)
	return nil
}

// applyChangePartitionLeader sets the partition's leader to the given replica
// and updates the partition epoch. If the partition epoch is greater than or
// equal to the specified epoch, this does nothing.
func (s *Server) applyChangePartitionLeader(stream, leader string, partitionID int32, epoch uint64) error {
	if err := s.metadata.ChangeLeader(stream, leader, partitionID, epoch); err != nil {
		return errors.Wrap(err, "failed to change partition leader")
	}

	s.logger.Debugf("fsm: Changed leader for partition [stream=%s, partition=%d] to %s",
		stream, partitionID, leader)
	return nil
}

// applyDeleteStream deletes the given stream partition. If this operation is
// being applied during recovery, this will only mark the stream with a
// tombstone. Tombstoned streams will be deleted after the recovery process
// completes.
func (s *Server) applyDeleteStream(streamName string, recovered bool, epoch uint64) error {
	stream := s.metadata.GetStream(streamName)
	if stream == nil {
		return ErrStreamNotFound
	}

	err := s.metadata.RemoveStream(stream, recovered, epoch)
	if err != nil {
		return errors.Wrap(err, "failed to delete stream")
	}

	s.logger.Debugf("fsm: Deleted stream %s", streamName)
	return nil
}

// applyPauseStream pauses the given stream partitions.
func (s *Server) applyPauseStream(stream string, partitions []int32, resumeAll bool) error {
	if err := s.metadata.PausePartitions(stream, partitions, resumeAll); err != nil {
		return errors.Wrap(err, "failed to pause stream")
	}

	s.logger.Debugf("fsm: Paused stream %s", stream)
	return nil
}

// fencePartitions sets the epoch of the given partitions of the stream (or all
// of them) to the index of the entry applied, so that requests made before it
// (which name the epoch they expect) can't apply after it.
func (s *Server) fencePartitions(streamName string, partitionIDs []int32, all bool, index uint64) {
	stream := s.metadata.GetStream(streamName)
	if stream == nil {
		return
	}
	for id, p := range stream.GetPartitions() {
		if !all && !containsInt32(partitionIDs, id) {
			continue
		}
		if p.GetEpoch() < index {
			p.SetEpoch(index)
		}
	}
}

func containsInt32(values []int32, value int32) bool {
	for _, v := range values {
		if v == value {
			return true
		}
	}
	return false
}

// applyResumeStream unpauses the given stream partitions in the metadata
// store. If the partitions are being recovered, they will not be started until
// after the recovery process completes. If they are not being recovered, the
// partitions will be started as a leader or follower if applicable.
func (s *Server) applyResumeStream(streamName string, partitionIDs []int32, recovered bool) error {
	for _, id := range partitionIDs {
		partition, err := s.metadata.ResumePartition(streamName, id, recovered)
		if err != nil {
			return errors.Wrap(err, "failed to resume partition in metadata store")
		}
		s.logger.Debugf("fsm: Resumed partition %s", partition)
	}
	return nil
}

// applySetStreamReadonly changes the stream partitions readonly flag in the
// metadata store.
func (s *Server) applySetStreamReadonly(streamName string, partitions []int32, readonly bool) error {
	if err := s.metadata.SetReadonly(streamName, partitions, readonly); err != nil {
		return errors.Wrap(err, "failed to set stream readonly flag")
	}

	s.logger.Debugf("fsm: Set stream %s readonly flag as %v", streamName, readonly)
	return nil
}

// applyCreateConsumerGroup adds the given consumer group to the metadata
// store. An error is returned if the consumer group already exists. If the
// group is being recovered, the member liveness checks won't be started until
// after the recovery process completes.
func (s *Server) applyCreateConsumerGroup(protoGroup *proto.ConsumerGroup, recovered bool) error {
	group, err := s.metadata.AddConsumerGroup(protoGroup, recovered)
	if err != nil {
		return errors.Wrap(err, "failed to add consumer group to metadata store")
	}

	s.logger.Debugf("fsm: Created consumer group %s", group)
	return nil
}

// applyJoinConsumerGroup adds the given consumer to the consumer group. An
// error is returned if the group does not exist, the consumer is already a
// member of the group, or any of the provided streams do not exist. If the
// group is being recovered, the consumer liveness check won't be started until
// after the recovery process completes.
func (s *Server) applyJoinConsumerGroup(groupID, consumerID string, streams []string, epoch uint64) error {
	if err := s.metadata.AddConsumerToGroup(groupID, consumerID, streams, epoch); err != nil {
		return errors.Wrap(err, "failed to add consumer to consumer group")
	}

	s.logger.Debugf("fsm: Added consumer %s to consumer group %s", consumerID, groupID)
	return nil
}

// applyLeaveConsumerGroup removes the given consumer from the consumer group.
// An error is returned if the group does not exist or the consumer is not a
// member of the group.
func (s *Server) applyLeaveConsumerGroup(groupID, consumerID string, epoch uint64) error {
	lastMember, err := s.metadata.RemoveConsumerFromGroup(groupID, consumerID, epoch)
	if err != nil {
		return errors.Wrap(err, "failed to remove consumer from consumer group")
	}

	msg := fmt.Sprintf("fsm: Removed consumer %s from consumer group %s", consumerID, groupID)
	if lastMember {
		msg += ", deleted group because it is now empty"
	}
	s.logger.Debugf(msg)
	return nil
}

// applyChangeConsumerGroupCoordinator sets the group's coordinator to the
// given broker and updates the group epoch. If the group epoch is greater than
// or equal to the specified epoch, this does nothing.
func (s *Server) applyChangeConsumerGroupCoordinator(groupID, coordinator string, epoch uint64) error {
	if err := s.metadata.ChangeGroupCoordinator(groupID, coordinator, epoch); err != nil {
		return errors.Wrap(err, "failed to change group coordinator")
	}

	s.logger.Debugf("fsm: Changed coordinator for consumer group %s to %s", groupID, coordinator)
	return nil
}
