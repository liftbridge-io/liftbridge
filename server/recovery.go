package server

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	"github.com/pkg/errors"

	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

const (
	// recoveryCheckInterval is how often the recovery watchdog checks whether
	// replay is done.
	recoveryCheckInterval = 250 * time.Millisecond

	// streamMarkerFile, in a stream's data directory, holds the creation
	// timestamp of the stream incarnation the data belongs to.
	streamMarkerFile = ".stream"
)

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
	// recorded is set while replaying the entries recorded at startup (see
	// entries): an entry that isn't one of them is new.
	recorded bool
	// until is the index of the last entry to replay.
	until uint64
	// entries are the command entries in the log, above the restored
	// snapshot, when the server started: any of them may have been applied
	// before.
	entries []recoveryEntry
	// applied is the index of the last entry the FSM applied (or of the
	// snapshot restored at startup).
	applied uint64
	// reconcile is set if, when recovery finishes, the metadata covers
	// everything applied before (all entries the server started with, or a
	// snapshot installed at runtime): stream data on disk that doesn't
	// belong to it is then removed (see reconcileStreamData).
	reconcile bool
	// logging is set while recovery logging is on (see startedRecovery).
	logging bool
	// retryStart is set if finishing recovery failed (it's retried).
	retryStart bool
	// watching is set while the recovery watchdog runs.
	watching bool
	// lastError is when the watchdog last logged a failure.
	lastError time.Time
	// stopped is set once the server is stopping: recovery no longer starts
	// anything.
	stopped bool
	// joinHold is set for a server that joins the cluster without Raft state
	// (a new server, or one that lost its data): everything it applies is
	// replayed recovered (not started) until it has applied joinIndex, the
	// index the metadata leader answered its join with. That's past any reset
	// of the state an earlier incarnation of the same server had (see
	// ResetServerOp), so no partition starts from that state.
	joinHold bool
	// joinIndex is the join's index (0 until the join is answered).
	joinIndex uint64
}

// holdUntil is the index replay runs to while joinHold is set.
func (r *recoveryState) holdUntil() uint64 {
	if r.joinIndex == 0 {
		return math.MaxUint64
	}
	return r.joinIndex
}

// isRecorded reports whether the entry is one of those recorded at startup.
func (r *recoveryState) isRecorded(index, term uint64) bool {
	i := sort.Search(len(r.entries), func(i int) bool { return r.entries[i].index >= index })
	return i < len(r.entries) && r.entries[i].index == index && r.entries[i].term == term
}

// creationTimestamp returns the creation timestamp of the stream as stored in
// snapshots and operations.
func creationTimestamp(s *stream) int64 {
	return s.GetCreationTime().UnixNano()
}

// streamDataDir returns the data directory of the given stream.
func (s *Server) streamDataDir(name string) string {
	return filepath.Join(s.config.DataDir, "streams", name)
}

// readStreamMarker returns the creation timestamp of the stream incarnation
// the data in the directory belongs to, if it's known.
func readStreamMarker(dir string) (int64, bool, error) {
	data, err := os.ReadFile(filepath.Join(dir, streamMarkerFile))
	if os.IsNotExist(err) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	ts, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return 0, false, nil // Unreadable: unknown
	}
	return ts, true, nil
}

// writeStreamMarker records the stream incarnation the data in the directory
// belongs to.
func writeStreamMarker(dir string, ts int64) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp := filepath.Join(dir, streamMarkerFile+".tmp")
	if err := os.WriteFile(tmp, []byte(strconv.FormatInt(ts, 10)), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, streamMarkerFile))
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
	s.metadata.restoreAdmitted(snap.Admitted)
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
		if l.Type == raft.LogCommand {
			r.entries = append(r.entries, recoveryEntry{index: l.Index, term: l.Term})
		}
	}

	if len(metas) == 0 && len(r.entries) == 0 {
		r.firstApply = true
		return nil
	}
	r.active = true
	r.recorded = true
	r.reconcile = true
	if len(r.entries) > 0 {
		r.until = r.entries[len(r.entries)-1].index
	}
	return nil
}

// caughtUp reports whether replay is done although no entry finished it: every
// recorded entry was applied or is gone (the uncommitted tail of the log when
// the server stopped, overwritten since). appliedIndex is Raft's applied
// index, read before. Must hold fsmMu.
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

// watchRecovery starts the recovery watchdog unless it runs: it finishes
// recovery when replay is done although no applied entry finished it (see
// recoveryState.caughtUp), and retries finishing it after a failure. Must hold
// fsmMu, after the Raft node is set.
func (s *Server) watchRecovery() {
	r := &s.recovery
	if r.watching || r.stopped {
		return
	}
	r.watching = true
	node := s.getRaft()
	s.startGoroutine(func() {
		ticker := time.NewTicker(recoveryCheckInterval)
		defer ticker.Stop()
		for !s.checkRecovery(node) {
			select {
			case <-s.shutdownCh:
				s.fsmMu.Lock()
				r.watching = false
				s.fsmMu.Unlock()
				return
			case <-ticker.C:
			}
		}
	})
}

// checkRecovery makes one watchdog check. It returns whether the watchdog is
// done (and marks it so).
func (s *Server) checkRecovery(node *raftNode) bool {
	s.fsmMu.Lock()
	defer s.fsmMu.Unlock()
	r := &s.recovery
	if node == nil || r.stopped || (!r.active && !r.retryStart) {
		r.watching = false
		return true
	}
	if r.active && !r.caughtUp(node.AppliedIndex(), node.store) {
		return false
	}
	if err := s.finishRecovery(r.applied); err != nil && time.Since(r.lastError) > 10*time.Second {
		s.logger.Errorf("Failed to finish metadata recovery, retrying: %v", err)
		r.lastError = time.Now()
	}
	return false
}

// finishRecovery ends replay: it deletes tombstoned streams, makes stream data
// on disk match the metadata (if it covers everything applied before), and
// starts the recovered streams and consumer groups. A failure is retried by
// the recovery watchdog. Must hold fsmMu.
func (s *Server) finishRecovery(epoch uint64) error {
	r := &s.recovery
	if r.stopped || (!r.active && !r.retryStart) {
		return nil
	}
	if r.joinHold {
		if r.joinIndex == 0 || !s.fsmAppliedThrough(r.joinIndex) {
			// Not past the join yet: keep replaying (see joinHold).
			r.active = true
			r.until = r.holdUntil()
			return nil
		}
		// Every epoch up to the join may have been led by an earlier
		// incarnation of this server, with data it no longer has.
		s.raiseStartupRaftIndex(r.joinIndex)
		if err := s.markLostData(); err != nil {
			r.retryStart = true
			s.watchRecovery()
			return err
		}
		if err := s.removeJoiningMarker(); err != nil {
			r.retryStart = true
			s.watchRecovery()
			return err
		}
		r.joinHold = false
		// Past its join, its log has every entry committed before it: it
		// may vote (see voteFenceTransport).
		s.voteFenced.Store(false)
	}
	wasActive := r.active
	r.firstApply = false
	r.active = false
	r.recorded = false
	r.until = 0
	r.entries = nil
	if r.logging {
		s.stoppedRecoveryLogging()
	}
	streams, groups, err := s.finishedRecovery(epoch, r.reconcile)
	r.retryStart = err != nil
	if err != nil {
		s.watchRecovery()
		return err
	}
	r.reconcile = false
	if wasActive {
		s.logger.Debugf("fsm: Finished replaying Raft log, recovered %d streams and %d consumer groups",
			streams, groups)
	}
	return nil
}

// reconcileStreamData makes the stream data on disk match the metadata, which
// covers everything applied before: data of a stream incarnation other than
// the metadata's (deleted and recreated meanwhile) is reset, and directories
// of streams the metadata doesn't have are removed. Data without a marker
// (written before markers existed) is taken to be the metadata's incarnation.
// Runs before recovered partitions start. Must hold fsmMu.
func (s *Server) reconcileStreamData() error {
	var firstErr error
	keep := make(map[string]bool)
	for _, stream := range s.metadata.GetStreams() {
		name := stream.GetName()
		keep[strings.SplitN(filepath.ToSlash(name), "/", 2)[0]] = true
		dir := s.streamDataDir(name)
		ts := creationTimestamp(stream)
		marker, ok, err := readStreamMarker(dir)
		if err == nil && ok && marker != ts {
			s.logger.Infof("fsm: Data of stream %s is of another incarnation of it, resetting it", name)
			err = s.metadata.resetStreamData(stream)
		}
		if err == nil && (!ok || marker != ts) {
			err = writeStreamMarker(dir, ts)
		}
		if err != nil && firstErr == nil {
			firstErr = errors.Wrapf(err, "failed to reconcile data of stream %s", name)
		}
	}

	streamsDir := filepath.Join(s.config.DataDir, "streams")
	dirs, err := os.ReadDir(streamsDir)
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrap(err, "failed to list stream data")
	}
	for _, dir := range dirs {
		if !dir.IsDir() || keep[dir.Name()] {
			continue
		}
		s.logger.Infof("fsm: Removing data of stream %s, which doesn't exist", dir.Name())
		if err := os.RemoveAll(filepath.Join(streamsDir, dir.Name())); err != nil && firstErr == nil {
			firstErr = errors.Wrapf(err, "failed to remove data of stream %s", dir.Name())
		}
	}
	return firstErr
}

// installSnapshot replaces the metadata with a snapshot sent by the metadata
// leader at runtime (this server lagged too far behind) and starts the result.
// The snapshot is at least as recent as anything applied here (Raft sends one
// only once the entries this server lacks are compacted), so stream data that
// doesn't belong to it is removed. Must hold fsmMu.
func (s *Server) installSnapshot(snap *proto.MetadataSnapshot) error {
	r := &s.recovery
	self := s.config.Clustering.ServerID

	// A failure here leaves partial metadata: Raft sends the snapshot again.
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
	s.raiseStartupRaftIndex(maxEpoch)

	s.logger.Debugf("fsm: Installed Raft snapshot, recovered %d streams", len(snap.Streams))
	r.active = true
	r.reconcile = true
	// The metadata is the snapshot's whatever happens next: a failure to
	// start partitions is retried (see finishRecovery), not reported to Raft
	// (which would treat the snapshot as not applied).
	if err := s.finishRecovery(r.applied); err != nil {
		s.logger.Errorf("Failed to start partitions of installed snapshot, retrying: %v", err)
	}
	return nil
}

// raiseStartupRaftIndex raises startupRaftIndex to the given index (see
// partition.mustFence).
func (s *Server) raiseStartupRaftIndex(index uint64) {
	for {
		cur := atomic.LoadUint64(&s.startupRaftIndex)
		if index <= cur || atomic.CompareAndSwapUint64(&s.startupRaftIndex, cur, index) {
			return
		}
	}
}

// fsmAppliedThrough reports whether the FSM has applied every command up to
// the given index. The index may be a configuration entry (the join's), which
// the FSM never sees: then Raft must have applied it, with no command left in
// between (see recoveryState.caughtUp). Must hold fsmMu.
func (s *Server) fsmAppliedThrough(index uint64) bool {
	r := &s.recovery
	if r.applied >= index {
		return true
	}
	v := s.raft.Load()
	if v == nil {
		return false
	}
	node := v.(*raftNode)
	if node.AppliedIndex() < index {
		return false
	}
	first, err := node.store.FirstIndex()
	if err != nil {
		return false
	}
	for i := r.applied + 1; i <= index; i++ {
		if i < first {
			continue // Compacted: covered by a snapshot, so applied
		}
		l := &raft.Log{}
		if err := node.store.GetLog(i, l); err == raft.ErrLogNotFound {
			continue // Covered by an installed snapshot, so applied
		} else if err != nil {
			return false
		}
		if l.Type == raft.LogCommand {
			return false // Still to be applied
		}
	}
	return true
}

// setJoinIndex records the index the metadata leader answered this server's
// join with (see recoveryState.joinHold), and ends replay if it's applied.
func (s *Server) setJoinIndex(index uint64) {
	if index == 0 {
		return // No boundary: keep holding (the join loop asks again)
	}
	s.fsmMu.Lock()
	defer s.fsmMu.Unlock()
	r := &s.recovery
	if !r.joinHold {
		return
	}
	r.joinIndex = index
	if r.active {
		r.until = index
	}
	// The index may be a configuration entry, which no apply reaches: the
	// watchdog ends replay once Raft applied it (see fsmAppliedThrough).
	// Without anything applied yet, the first apply takes the index.
	r.active = true
	s.watchRecovery()
	if s.fsmAppliedThrough(index) {
		if err := s.finishRecovery(r.applied); err != nil {
			s.logger.Errorf("Failed to finish metadata recovery, retrying: %v", err)
		}
	}
}

// joiningMarker is a file in the data directory of a server that joins the
// cluster without its data: until it's past its join (see
// recoveryState.joinHold), every start joins again and holds its partitions.
const joiningMarker = "joining-without-data"

func (s *Server) joiningMarkerPath() string {
	return filepath.Join(s.config.DataDir, joiningMarker)
}

// writeJoiningMarker durably records that this server joins without its data,
// with the nonce that identifies the join (see RaftJoinRequest).
func (s *Server) writeJoiningMarker(nonce string) error {
	if err := os.MkdirAll(s.config.DataDir, 0o755); err != nil {
		return errors.Wrap(err, "failed to create data directory")
	}
	tmp := s.joiningMarkerPath() + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return errors.Wrap(err, "failed to write the joining marker")
	}
	_, err = f.WriteString(nonce)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, s.joiningMarkerPath())
	}
	if err != nil {
		return errors.Wrap(err, "failed to write the joining marker")
	}
	return errors.Wrap(syncDirectory(s.config.DataDir), "failed to write the joining marker")
}

// readJoiningMarker returns the nonce of the join in progress (see
// writeJoiningMarker), giving one to a marker without, and whether the join
// was answered as a first admission (see RaftJoinResponse.fresh).
func (s *Server) readJoiningMarker() (string, bool, error) {
	data, err := os.ReadFile(s.joiningMarkerPath())
	if err != nil {
		return "", false, errors.Wrap(err, "failed to read the joining marker")
	}
	fields := strings.Fields(string(data))
	if len(fields) > 0 {
		return fields[0], len(fields) > 1 && fields[1] == "fresh", nil
	}
	nonce := newJoinNonce()
	return nonce, false, s.writeJoiningMarker(nonce)
}

// markFresh records that this server's join admitted it for the first time (it
// had no data to lose, see RaftJoinResponse.fresh) and lets it vote. Recorded
// in the joining marker first, so it holds after a restart. It reports whether
// that succeeded.
func (s *Server) markFresh() bool {
	if !s.voteFenced.Load() {
		return true
	}
	if _, err := os.Stat(s.joiningMarkerPath()); err == nil {
		if err := s.writeJoiningMarker(s.joinNonce + " fresh"); err != nil {
			s.logger.Errorf("Failed to record the admission: %v", err)
			return false
		}
	}
	s.voteFenced.Store(false)
	return true
}

// newJoinNonce returns a random join nonce.
func newJoinNonce() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// removeJoiningMarker records that this server is past its join.
func (s *Server) removeJoiningMarker() error {
	if err := os.Remove(s.joiningMarkerPath()); err != nil && !os.IsNotExist(err) {
		return errors.Wrap(err, "failed to remove the joining marker")
	}
	return errors.Wrap(syncDirectory(s.config.DataDir), "failed to remove the joining marker")
}

// joinHolding reports whether this server holds its partitions until it's
// past its join (see recoveryState.joinHold).
func (s *Server) joinHolding() bool {
	s.fsmMu.Lock()
	defer s.fsmMu.Unlock()
	return s.recovery.joinHold
}

// syncDirectory makes changes to a directory's entries durable.
func syncDirectory(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	d.Close()
	return err
}

// markLostData marks the partitions this server leads as the only ISR member
// after joining without its data (see partition.lostData): they had no other
// in-sync replica to move to. Must hold fsmMu.
func (s *Server) markLostData() error {
	self := s.config.Clustering.ServerID
	for _, stream := range s.metadata.GetStreams() {
		for _, p := range stream.GetPartitions() {
			leader, _ := p.GetLeader()
			isr := p.GetISR()
			if leader != self || len(isr) != 1 || isr[0] != self || len(p.GetReplicas()) <= 1 {
				continue
			}
			if err := p.markLostData(); err != nil {
				return errors.Wrapf(err, "failed to mark partition %s as lost", p)
			}
			s.logger.Errorf("Partition %s: this server was its only in-sync replica and rejoined "+
				"without its data. The partition stays offline: any committed messages are only on "+
				"replicas that were out of sync. To accept the loss and lead it empty, remove %s from "+
				"its data directory and restart this server", p, lostDataMarker)
		}
	}
	return nil
}
