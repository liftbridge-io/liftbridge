package server

import (
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	"github.com/pkg/errors"

	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

// recoveryCheckInterval is how often the recovery watchdog checks whether
// replay is done.
const recoveryCheckInterval = 250 * time.Millisecond

// recoveryEntry is a Raft command entry present in the log when the server
// started.
type recoveryEntry struct {
	index uint64
	term  uint64
}

// recoveryState tracks the replay of metadata the server had when it started.
// While replay is active, streams and consumer groups are created "recovered"
// (not started) and deleted streams are only tombstoned, since the entries
// being applied may have been applied before the server stopped (their data
// is on disk). Guarded by Server.fsmMu.
type recoveryState struct {
	// firstApply is set for a server that started without metadata to replay
	// (none was applied before): recovery then replays up to the latest
	// committed entry seen at the first apply.
	firstApply bool
	// active is set while replaying.
	active bool
	// until is the index of the last entry to replay.
	until uint64
	// entries are the command entries in the log, above the restored
	// snapshot, when the server started: any of them may have been applied
	// before.
	entries []recoveryEntry
	// applied is the index of the last entry the FSM applied (or of the
	// snapshot restored at startup).
	applied uint64
	// incarnations are, during replay, the possible creation times of the
	// data on disk of each stream: those of the restored snapshot and of the
	// recorded entries creating it.
	incarnations map[string][]int64
	// logging is set while recovery logging is on (see startedRecovery).
	logging bool
	// retryStart is set if starting recovered partitions failed.
	retryStart bool
	// stopped is set once the server is stopping: recovery no longer starts
	// anything.
	stopped bool
}

// creationTimestamp returns the creation timestamp of the stream as stored in
// snapshots and operations.
func creationTimestamp(s *stream) int64 {
	t := s.GetCreationTime()
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

// readSnapshot reads a metadata snapshot written by fsmSnapshot.Persist.
func readSnapshot(r io.Reader) (*proto.MetadataSnapshot, error) {
	sizeBuf := make([]byte, 4)
	if _, err := io.ReadFull(r, sizeBuf); err != nil {
		return nil, err
	}
	buf := make([]byte, binary.BigEndian.Uint32(sizeBuf))
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	snap := &proto.MetadataSnapshot{}
	if err := snap.Unmarshal(buf); err != nil {
		return nil, err
	}
	return snap, nil
}

// restoreMetadata replaces the metadata with the snapshot's. Streams and
// groups are created recovered: they start when recovery finishes.
func (s *Server) restoreMetadata(snap *proto.MetadataSnapshot) error {
	if err := s.metadata.Reset(); err != nil {
		return err
	}
	for _, stream := range snap.Streams {
		if err := s.applyCreateStream(stream, true, 0); err != nil {
			return err
		}
	}
	for _, group := range snap.Groups {
		if err := s.applyCreateConsumerGroup(group, true); err != nil {
			return err
		}
	}
	return nil
}

// prepareRecovery runs before the Raft node starts, for a server with existing
// Raft state: it restores the latest snapshot (Raft is configured not to) and
// records the command entries above it, which may have been applied before
// the server stopped and are replayed as recovered. Without either, the
// server starts as one without metadata (see recoveryState.firstApply).
func (s *Server) prepareRecovery(snapshots raft.SnapshotStore, logStore raft.LogStore) error {
	s.fsmMu.Lock()
	defer s.fsmMu.Unlock()
	r := &s.recovery
	r.incarnations = make(map[string][]int64)

	metas, err := snapshots.List()
	if err != nil {
		return errors.Wrap(err, "failed to list snapshots")
	}
	if len(metas) > 0 {
		// Raft takes its index and configuration from the latest snapshot,
		// so it must be the one restored: falling back to an older one would
		// skip the entries in between.
		_, source, err := snapshots.Open(metas[0].ID)
		if err != nil {
			return errors.Wrapf(err, "failed to open snapshot %s", metas[0].ID)
		}
		snap, err := readSnapshot(source)
		source.Close()
		if err != nil {
			return errors.Wrapf(err, "failed to read snapshot %s", metas[0].ID)
		}
		if err := s.restoreMetadata(snap); err != nil {
			return errors.Wrapf(err, "failed to restore snapshot %s", metas[0].ID)
		}
		for _, stream := range snap.Streams {
			r.incarnations[stream.Name] = append(r.incarnations[stream.Name], stream.CreationTimestamp)
		}
		r.applied = metas[0].Index
		s.logger.Debugf("fsm: Restored Raft state from snapshot %s, recovered %d streams",
			metas[0].ID, len(snap.Streams))
	}

	first, err := logStore.FirstIndex()
	if err != nil {
		return err
	}
	last, err := logStore.LastIndex()
	if err != nil {
		return err
	}
	if first <= r.applied {
		first = r.applied + 1
	}
	for i := first; first > 0 && i <= last; i++ {
		l := &raft.Log{}
		if err := logStore.GetLog(i, l); err != nil {
			return errors.Wrapf(err, "failed to read Raft log entry %d", i)
		}
		if l.Type != raft.LogCommand {
			continue
		}
		r.entries = append(r.entries, recoveryEntry{index: l.Index, term: l.Term})
		op := &proto.RaftLog{}
		if err := op.Unmarshal(l.Data); err == nil && op.Op == proto.Op_CREATE_STREAM &&
			op.CreateStreamOp != nil && op.CreateStreamOp.Stream != nil {
			stream := op.CreateStreamOp.Stream
			r.incarnations[stream.Name] = append(r.incarnations[stream.Name], stream.CreationTimestamp)
		}
	}

	if len(metas) == 0 && len(r.entries) == 0 {
		r.firstApply = true
		return nil
	}
	r.active = true
	if len(r.entries) > 0 {
		r.until = r.entries[len(r.entries)-1].index
	}
	return nil
}

// caughtUp reports whether replay is done although no entry finished
// it: every recorded entry was applied or is gone (the uncommitted tail of the
// log when the server stopped, overwritten since). appliedIndex is Raft's
// applied index, read before. Must hold fsmMu.
func (r *recoveryState) caughtUp(appliedIndex uint64, store raft.LogStore) bool {
	// The FSM has applied everything up to Raft's applied index if no
	// command is in between: Raft advances it before the FSM applies the
	// entries handed to it, and only commands reach the FSM.
	caughtUp := r.applied
	if appliedIndex > caughtUp {
		first, err := store.FirstIndex()
		if err != nil {
			return false
		}
		for i := caughtUp + 1; i <= appliedIndex; i++ {
			if i < first {
				continue // Compacted: covered by a snapshot, so applied
			}
			l := &raft.Log{}
			if err := store.GetLog(i, l); err != nil {
				return false
			}
			if l.Type == raft.LogCommand {
				return false // Still to be applied
			}
		}
		caughtUp = appliedIndex
	}

	// Raft removes a log's tail from the first conflicting entry on, so if
	// the first recorded entry not applied yet is gone (or replaced), so are
	// all after it.
	for _, e := range r.entries {
		if e.index <= caughtUp {
			continue
		}
		l := &raft.Log{}
		if err := store.GetLog(e.index, l); err == raft.ErrLogNotFound {
			return true
		} else if err != nil {
			return false
		}
		return l.Term != e.term
	}
	return true
}

// watchRecovery finishes recovery when replay is done although no applied
// entry finished it (see recoveryState.caughtUp), and retries starting recovered
// partitions after a failure.
func (s *Server) watchRecovery(node *raftNode) {
	ticker := time.NewTicker(recoveryCheckInterval)
	defer ticker.Stop()
	for {
		if done := s.checkRecovery(node); done {
			return
		}
		select {
		case <-s.shutdownCh:
			return
		case <-ticker.C:
		}
	}
}

func (s *Server) checkRecovery(node *raftNode) bool {
	s.fsmMu.Lock()
	defer s.fsmMu.Unlock()
	r := &s.recovery
	if r.stopped || (!r.active && !r.retryStart) {
		return true
	}
	if r.active && !r.caughtUp(node.AppliedIndex(), node.store) {
		return false
	}
	if err := s.finishRecovery(r.applied); err != nil {
		s.logger.Errorf("Failed to start recovered partitions, retrying: %v", err)
	}
	return false
}

// finishRecovery ends replay: it starts the recovered streams and consumer
// groups and deletes tombstoned streams. Must hold fsmMu.
func (s *Server) finishRecovery(epoch uint64) error {
	r := &s.recovery
	if r.stopped || (!r.active && !r.retryStart) {
		return nil
	}
	wasActive := r.active
	r.firstApply = false
	r.active = false
	r.until = 0
	r.entries = nil
	r.incarnations = nil
	if r.logging {
		s.stoppedRecoveryLogging()
	}
	streams, groups, err := s.finishedRecovery(epoch)
	r.retryStart = err != nil
	if wasActive {
		s.logger.Debugf("fsm: Finished replaying Raft log, recovered %d streams and %d consumer groups",
			streams, groups)
	}
	return err
}

// installSnapshot replaces the metadata with a snapshot sent by the metadata
// leader at runtime (this server lagged too far behind): it removes stream
// data the snapshot doesn't have, restores, and starts the result. Must hold
// fsmMu.
func (s *Server) installSnapshot(snap *proto.MetadataSnapshot) error {
	r := &s.recovery
	self := s.config.Clustering.ServerID

	// The snapshot is at least as recent as anything applied here (Raft
	// sends one only once the entries this server lacks are compacted), so
	// a stream it lacks is gone, and a stream whose data on disk is of
	// another incarnation (deleted and recreated meanwhile) is stale.
	snapTimes := make(map[string]int64, len(snap.Streams))
	for _, stream := range snap.Streams {
		snapTimes[stream.Name] = stream.CreationTimestamp
	}
	streamsDir := filepath.Join(s.config.DataDir, "streams")
	var stale []string
	dirs, err := os.ReadDir(streamsDir)
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrap(err, "failed to list stream data")
	}
	for _, dir := range dirs {
		if !dir.IsDir() {
			continue
		}
		name := dir.Name()
		snapTime, ok := snapTimes[name]
		if !ok {
			stale = append(stale, name)
			continue
		}
		// While replaying, metadata may lag the data on disk: compare with
		// every incarnation the data may be of.
		var possible []int64
		if r.active {
			possible = r.incarnations[name]
		} else if stream := s.metadata.GetStream(name); stream != nil {
			possible = []int64{creationTimestamp(stream)}
		}
		match := false
		for _, t := range possible {
			if t == snapTime {
				match = true
				break
			}
		}
		if !match {
			stale = append(stale, name)
		}
	}

	if err := s.metadata.Reset(); err != nil {
		return err
	}
	for _, name := range stale {
		s.logger.Infof("fsm: Removing data of stream %s, which the installed snapshot doesn't have", name)
		if err := os.RemoveAll(filepath.Join(streamsDir, name)); err != nil {
			return errors.Wrapf(err, "failed to remove data of stream %s", name)
		}
	}
	if err := s.restoreMetadata(snap); err != nil {
		return err
	}

	// Partitions this server leads in the snapshot may be led in epochs it
	// led with state it no longer has: fence them (see partition.mustFence).
	var maxEpoch uint64
	for _, stream := range snap.Streams {
		for _, p := range stream.Partitions {
			if p.Leader == self && p.LeaderEpoch > maxEpoch {
				maxEpoch = p.LeaderEpoch
			}
		}
	}
	for {
		cur := atomic.LoadUint64(&s.startupRaftIndex)
		if maxEpoch <= cur || atomic.CompareAndSwapUint64(&s.startupRaftIndex, cur, maxEpoch) {
			break
		}
	}

	s.logger.Debugf("fsm: Installed Raft snapshot, recovered %d streams", len(snap.Streams))
	r.active = true
	return s.finishRecovery(r.applied)
}
