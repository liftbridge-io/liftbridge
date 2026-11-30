// Package commitlog provides an implementation for a file-backed write-ahead log.
package commitlog

import (
	"io"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	atomic_file "github.com/natefinch/atomic"
	"github.com/pkg/errors"

	"github.com/liftbridge-io/liftbridge/server/logger"
)

// ErrSegmentNotFound is returned if the segment could not be found.
var ErrSegmentNotFound = errors.New("segment not found")

// ErrIncorrectOffset is returned if the offset is incorrect. This is used in case Optimistic
// Concurrency Control is activated.
var ErrIncorrectOffset = errors.New("incorrect offset")

const (
	logFileSuffix               = ".log"
	indexFileSuffix             = ".index"
	hwFileName                  = "replication-offset-checkpoint"
	defaultMaxSegmentBytes      = 1073741824
	defaultHWCheckpointInterval = 5 * time.Second
	defaultCleanerInterval      = 5 * time.Minute
)

// commitLog implements the CommitLog interface, which is a durable write-ahead
// log.
type commitLog struct {
	readonly         int32 // Atomic flag
	deleteCleaner    *deleteCleaner
	compactCleaner   *compactCleaner
	name             string
	mu               sync.RWMutex
	hw               int64
	closed           chan struct{}
	segments         []*segment
	vActiveSegment   *segment
	hwWaiters        map[contextReader]chan bool
	leaderEpochCache *leaderEpochCache
	deleted          bool
	cleanMu          sync.Mutex // Serializes Clean
	appendMu         sync.Mutex // Serializes appends with segment rolls
	checkpointMu     sync.Mutex // Serializes flushes and HW checkpoints (taken before mu)
	writeGen         uint64     // Atomic: bumped by every write to the log
	syncedGen        uint64     // writeGen at the last flush (guarded by checkpointMu)
	checkpointedHW   int64      // HW in the checkpoint file (guarded by checkpointMu)
	truncatedBelow   int64      // Lowest offset truncated since the current compaction run started (guarded by mu)
	Options
}

// Options contains settings for configuring a commitLog.
type Options struct {
	Name                 string        // commitLog name
	Path                 string        // Path to log directory
	MaxSegmentBytes      int64         // Max bytes a Segment can contain before creating a new one
	MaxSegmentAge        time.Duration // Max time before a new log segment is rolled out.
	MaxLogBytes          int64         // Retention by bytes
	MaxLogMessages       int64         // Retention by messages
	MaxLogAge            time.Duration // Retention by age
	Compact              bool          // Run compaction on log clean
	CompactMaxGoroutines int           // Max number of goroutines to use in a log compaction
	CleanerInterval      time.Duration // Frequency to enforce retention policy
	HWCheckpointInterval time.Duration // Frequency to checkpoint HW to disk (and flush the log)
	FlushInterval        time.Duration // Frequency to flush (fsync) the log, if shorter than HWCheckpointInterval
	ConcurrencyControl   bool          // Optimistic Concurrency Control
	Logger               logger.Logger

	compactHook func() // Tests: called before each compacted segment is installed
	appendHook  func() // Tests: called between picking the active segment and writing to it
}

// New creates a new CommitLog and starts a background goroutine which
// periodically checkpoints the high watermark to disk.
func New(opts Options) (CommitLog, error) {
	if opts.Path == "" {
		return nil, errors.New("path is empty")
	}

	if opts.Logger == nil {
		opts.Logger = logger.NewLogger(0)
		opts.Logger.Silent(true)
	}

	if opts.MaxSegmentBytes == 0 {
		opts.MaxSegmentBytes = defaultMaxSegmentBytes
	}
	if opts.HWCheckpointInterval == 0 {
		opts.HWCheckpointInterval = defaultHWCheckpointInterval
	}
	if opts.CleanerInterval == 0 {
		opts.CleanerInterval = defaultCleanerInterval
	}

	cleanerOpts := deleteCleanerOptions{
		Name:   opts.Path,
		Logger: opts.Logger,
	}
	cleanerOpts.Retention.Bytes = opts.MaxLogBytes
	cleanerOpts.Retention.Messages = opts.MaxLogMessages
	cleanerOpts.Retention.Age = opts.MaxLogAge
	cleaner := newDeleteCleaner(cleanerOpts)

	compactCleanerOpts := compactCleanerOptions{
		Name:          opts.Name,
		Logger:        opts.Logger,
		MaxGoroutines: opts.CompactMaxGoroutines,
	}
	compactCleaner := newCompactCleaner(compactCleanerOpts)

	path, _ := filepath.Abs(opts.Path)
	epochCache, err := newLeaderEpochCache(opts.Name, path, opts.Logger)
	if err != nil {
		return nil, err
	}

	l := &commitLog{
		Options:          opts,
		name:             filepath.Base(path),
		deleteCleaner:    cleaner,
		compactCleaner:   compactCleaner,
		hw:               -1,
		checkpointedHW:   -1,
		syncedGen:        ^uint64(0), // Sync once after opening (data may be only in the page cache)
		closed:           make(chan struct{}),
		hwWaiters:        make(map[contextReader]chan bool),
		leaderEpochCache: epochCache,
	}

	if err := l.init(); err != nil {
		return nil, err
	}

	if err := l.open(); err != nil {
		return nil, err
	}

	// After an unclean shutdown, the leader epoch checkpoint file could be
	// ahead of the log (as the log is flushed asynchronously by default). To
	// account for this, remove all entries from the leader epoch checkpoint
	// file where the offset is greater than the log end offset.
	if err := l.leaderEpochCache.ClearLatest(l.activeSegment().NextOffset()); err != nil {
		return nil, err
	}

	// The earliest leader epoch may not be flushed during a hard failure.
	// Recover it here. Use the first segment's base offset, as Clean does,
	// not its first message: compaction may have removed the messages at the
	// start of an epoch, and that must not move the epoch's start.
	if err := l.leaderEpochCache.ClearEarliest(l.segments[0].BaseOffset); err != nil {
		return nil, err
	}

	// Add leader epochs the log has but the checkpoint file doesn't (it's
	// updated after messages are written).
	if err := l.repairLeaderEpochs(); err != nil {
		return nil, err
	}

	go l.flushLoop()
	go l.cleanerLoop()

	return l, nil
}

func (l *commitLog) init() error {
	err := os.MkdirAll(l.Path, 0755)
	if err != nil {
		return errors.Wrap(err, "mkdir failed")
	}
	return nil
}

func (l *commitLog) open() error {
	files, err := os.ReadDir(l.Path)
	if err != nil {
		return errors.Wrap(err, "read dir failed")
	}
	for _, file := range files {
		// Remove temporary segments left by a truncation or compaction that
		// was interrupted. A later one would otherwise append after their
		// stale contents.
		if isTempSegmentFile(file.Name()) {
			if err := os.Remove(filepath.Join(l.Path, file.Name())); err != nil {
				return errors.Wrap(err, "failed to remove temporary segment file")
			}
			continue
		}
		// If this file is an index file, make sure it has a corresponding .log
		// file.
		if strings.HasSuffix(file.Name(), indexFileSuffix) {
			_, err := os.Stat(filepath.Join(
				l.Path, strings.Replace(file.Name(), indexFileSuffix, logFileSuffix, 1)))
			if os.IsNotExist(err) {
				if err := os.Remove(filepath.Join(l.Path, file.Name())); err != nil {
					return err
				}
			} else if err != nil {
				return errors.Wrap(err, "stat file failed")
			}
		} else if strings.HasSuffix(file.Name(), logFileSuffix) {
			offsetStr := strings.TrimSuffix(file.Name(), logFileSuffix)
			baseOffset, err := strconv.Atoi(offsetStr)
			if err != nil {
				return err
			}
			segment, err := newSegment(l.Path, int64(baseOffset), l.MaxSegmentBytes, false, "")
			if err != nil {
				return err
			}
			l.segments = append(l.segments, segment)
		} else if file.Name() == hwFileName {
			// Recover high watermark.
			b, err := os.ReadFile(filepath.Join(l.Path, file.Name()))
			if err != nil {
				return errors.Wrap(err, "read high watermark file failed")
			}
			hw, err := strconv.ParseInt(string(b), 10, 64)
			if err != nil {
				return errors.Wrap(err, "parse high watermark file failed")
			}
			l.hw = hw
			l.checkpointedHW = hw
		}
	}
	// Make each segment's log and index agree after an unclean shutdown.
	// Only the last segment can have data discarded (see segment.recover).
	recoveryTruncated := false
	for i, segment := range l.segments {
		truncated, err := segment.recover(i == len(l.segments)-1, l.Logger)
		if err != nil {
			return errors.Wrapf(err, "failed to recover segment %s", segment.logPath())
		}
		recoveryTruncated = recoveryTruncated || truncated
	}
	if len(l.segments) == 0 {
		segment, err := newSegment(l.Path, 0, l.MaxSegmentBytes, true, "")
		if err != nil {
			return err
		}
		l.segments = append(l.segments, segment)
	}
	activeSegment := l.segments[len(l.segments)-1]
	atomic.StorePointer((*unsafe.Pointer)(unsafe.Pointer(&l.vActiveSegment)),
		unsafe.Pointer(activeSegment))
	// If recovery discarded data, the checkpointed HW can point past the new
	// end of the log; left there, messages appended at those offsets would
	// count as committed before being replicated. (Without truncation, a HW
	// past the log end is a normal follower state: followers take the
	// leader's HW before fetching the data.)
	if newest := l.NewestOffset(); recoveryTruncated && l.hw > newest {
		l.Logger.Warnf("High watermark %d of log %s is past its end, lowering it to %d",
			l.hw, l.Name, newest)
		l.hw = newest
		// Persist it now: if the process died before the next checkpoint,
		// the next open wouldn't truncate anything and would keep the old HW.
		if err := l.writeHWCheckpoint(l.hw); err != nil {
			return errors.Wrap(err, "failed to checkpoint high watermark")
		}
	}
	return nil
}

// isTempSegmentFile reports whether name is a temporary segment file, created
// while truncating or compacting a segment.
func isTempSegmentFile(name string) bool {
	for _, suffix := range []string{cleanedSuffix, truncatedSuffix} {
		if strings.HasSuffix(name, logSuffix+suffix) || strings.HasSuffix(name, indexSuffix+suffix) {
			return true
		}
	}
	return false
}

// Append writes the given batch of messages to the log and returns their
// corresponding offsets in the log. This will return ErrCommitLogReadonly if
// the log is in readonly mode.
func (l *commitLog) Append(msgs []*Message) ([]int64, error) {
	if l.IsReadonly() {
		return nil, ErrCommitLogReadonly
	}
	// A roll between picking the active segment and writing to it would
	// take the new segment's base offset from the old one's end while the
	// write adds those offsets to the old one.
	l.appendMu.Lock()
	defer l.appendMu.Unlock()
	if _, err := l.checkAndPerformSplit(); err != nil {
		return nil, err
	}
	var (
		segment          = l.activeSegment()
		basePosition     = segment.Position()
		baseOffset       = segment.NextOffset()
		ms, entries, err = newMessageSetFromProto(baseOffset, basePosition, msgs, l.IsConcurrencyControlEnabled())
	)
	if err != nil {
		return nil, err
	}
	if l.appendHook != nil {
		l.appendHook()
	}
	return l.append(segment, ms, entries)
}

// AppendMessageSet writes the given message set data to the log and returns
// the corresponding offsets in the log. This can be called even if the log is
// in readonly mode to allow for reconciliation, e.g. when replicating from
// another log.
func (l *commitLog) AppendMessageSet(ms []byte) ([]int64, error) {
	l.appendMu.Lock() // See Append
	defer l.appendMu.Unlock()
	if _, err := l.checkAndPerformSplit(); err != nil {
		return nil, err
	}
	var (
		segment      = l.activeSegment()
		basePosition = segment.Position()
		entries      = entriesForMessageSet(basePosition, ms)
	)
	return l.append(segment, ms, entries)
}

func (l *commitLog) append(segment *segment, ms []byte, entries []*entry) ([]int64, error) {
	prevOffset := segment.NextOffset() - 1
	if err := segment.WriteMessageSet(ms, entries); err != nil {
		return nil, err
	}
	var (
		lastLeaderEpoch = l.leaderEpochCache.LastLeaderEpoch()
		offsets         = make([]int64, len(entries))
	)
	for i, entry := range entries {
		// Check if message is in a new leader epoch.
		if entry.LeaderEpoch > lastLeaderEpoch {
			// The epoch starts after the previous message, not at this one:
			// a follower replicating a compacted range receives offsets with
			// gaps, and the epoch's first messages may be the removed ones.
			// Every replica must agree on where an epoch starts.
			if err := l.leaderEpochCache.AssignAfterGap(entry.LeaderEpoch, prevOffset+1); err != nil {
				return nil, err
			}
			lastLeaderEpoch = entry.LeaderEpoch
		}
		prevOffset = entry.Offset
		offsets[i] = entry.Offset
	}
	atomic.AddUint64(&l.writeGen, 1)
	return offsets, nil
}

// NewestOffset returns the offset of the last message in the log or -1 if
// empty.
func (l *commitLog) NewestOffset() int64 {
	return l.activeSegment().NextOffset() - 1
}

// OldestOffset returns the offset of the first message in the log or -1 if
// empty.
func (l *commitLog) OldestOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segments[0].FirstOffset()
}

// EarliestOffsetAfterTimestamp returns the earliest offset whose timestamp is
// greater than or equal to the given timestamp.
func (l *commitLog) EarliestOffsetAfterTimestamp(timestamp int64) (int64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	// Find the first segment whose base timestamp is greater than the given
	// timestamp.
	idx, err := findSegmentIndexByTimestamp(l.segments, timestamp)
	if err == io.EOF {
		// EOF indicates there is no such segment, meaning the timestamp is
		// beyond the end of the log so return the next assignable offset.
		return l.segments[len(l.segments)-1].NextOffset(), nil
	}
	if err != nil {
		return 0, errors.Wrap(err, "failed to find log segment for timestamp")
	}
	// Search the previous segment for the first entry whose timestamp is
	// greater than or equal to the given timestamp. If this is the first
	// segment, just search it.
	var seg *segment
	if idx == 0 {
		seg = l.segments[0]
	} else {
		seg = l.segments[idx-1]
	}
	entry, err := seg.findEntryByTimestamp(timestamp)
	if err == nil {
		return entry.Offset, nil
	}
	if err != ErrEntryNotFound && err != io.EOF {
		return 0, errors.Wrap(err, "failed to find log entry for timestamp")
	}
	// This indicates there are no entries in the segment whose timestamp
	// is greater than or equal to the target timestamp. In this case, search
	// the next segment if there is one. If there isn't, the timestamp is
	// beyond the end of the log so return the next assignable offset.
	if idx < len(l.segments)-1 {
		seg = l.segments[idx]
		entry, err := seg.findEntryByTimestamp(timestamp)
		if err != nil {
			return 0, errors.Wrap(err, "failed to find log entry for timestamp")
		}
		return entry.Offset, nil
	}
	return l.segments[len(l.segments)-1].NextOffset(), nil
}

// LatestOffsetBeforeTimestamp returns the latest offset whose timestamp is less
// than or equal to the given timestamp.
func (l *commitLog) LatestOffsetBeforeTimestamp(timestamp int64) (int64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	// Find the first segment whose base timestamp is greater than the given
	// timestamp.
	idx, err := findSegmentIndexByTimestamp(l.segments, timestamp)
	if err != nil {
		return 0, errors.Wrap(err, "failed to find log segment for timestamp")
	}
	// Search the previous segment for the first entry whose timestamp is
	// greater than or equal to the given timestamp. If this is the first
	// segment, just search it.
	var seg *segment
	if idx == 0 {
		seg = l.segments[0]
		// if the given timestamp is before the start of the stream return an
		// error.
		if timestamp < seg.FirstWriteTime() {
			return 0, errors.New("timestamp is before the beginning of the log")
		}
	} else {
		seg = l.segments[idx-1]
	}

	// Find entry equal to or greater than the given timestamp.
	entry, err := seg.findEntryByTimestamp(timestamp)
	if err == nil {
		// If it's an exact match, return the offset.
		if entry.Timestamp == timestamp {
			return entry.Offset, nil
		}

		// Otherwise we want the previous offset.
		return entry.Offset - 1, nil
	}

	if err != ErrEntryNotFound && err != io.EOF {
		return 0, errors.Wrap(err, "failed to find log entry for timestamp")
	}

	return seg.lastOffset, nil
}

// SetHighWatermark sets the high watermark on the log. All messages up to and
// including the high watermark are considered committed.
func (l *commitLog) SetHighWatermark(hw int64) {
	l.mu.Lock()
	if hw > l.hw {
		l.hw = hw
		l.notifyHWChange()
	}
	l.mu.Unlock()
	// TODO: should we flush the HW to disk here?
}

// OverrideHighWatermark sets the high watermark on the log using the given
// value, even if the value is less than the current HW (e.g. to lower it to
// the log end when a server becomes leader).
func (l *commitLog) OverrideHighWatermark(hw int64) {
	l.mu.Lock()
	l.hw = hw
	l.notifyHWChange()
	l.mu.Unlock()
}

// notifyHWChange signals all HW waiters to wake up because the HW has changed.
// This must be called within the log mutex.
func (l *commitLog) notifyHWChange() {
	for r, ch := range l.hwWaiters {
		ch <- false
		delete(l.hwWaiters, r)
	}
}

// notifyReadonly signals all HW waiters to wake up if the HW is caught up to
// the LEO because the log has become readonly. This must be called within the
// log mutex.
func (l *commitLog) notifyReadonly() {
	if l.hw < l.NewestOffset() {
		return
	}
	// HW is caught up to LEO so notify HW waiters.
	for r, ch := range l.hwWaiters {
		ch <- true
		delete(l.hwWaiters, r)
	}
}

// waitForHW registers an HW waiter and returns a channel which will receive a
// bool either when the HW changes (false) or the log has become readonly
// (true).
func (l *commitLog) waitForHW(r contextReader, hw int64) <-chan bool {
	wait := make(chan bool, 1)
	l.mu.Lock()
	if l.hw != hw {
		// HW has changed since reader last checked so they can unblock now.
		wait <- false
	} else if l.hw == l.NewestOffset() && l.IsReadonly() {
		// Log is readonly and HW is caught up to LEO so return an error to reader.
		wait <- true
	} else {
		// Reader needs to wait for HW to advance.
		l.hwWaiters[r] = wait
	}
	l.mu.Unlock()
	return wait
}

func (l *commitLog) removeHWWaiter(r contextReader) {
	l.mu.Lock()
	delete(l.hwWaiters, r)
	l.mu.Unlock()
}

// HighWatermark returns the high watermark for the log.
func (l *commitLog) HighWatermark() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.hw
}

// NewLeaderEpoch records that the given leader epoch starts at the next
// offset, if it's newer than the log's latest epoch. It must not run
// concurrently with appends.
func (l *commitLog) NewLeaderEpoch(epoch uint64) error {
	if epoch <= l.leaderEpochCache.LastLeaderEpoch() {
		return nil
	}
	return l.leaderEpochCache.Assign(epoch, l.activeSegment().NextOffset())
}

// LastOffsetForLeaderEpoch returns the largest leader epoch in the log that
// is at most the given one, and that epoch's last offset (inclusive): the
// offset before the next epoch's start offset, or the log end offset if it's
// the latest epoch. If no epoch in the log is at most the given one, it
// returns epoch 0 and the offset before the log's first epoch; if the log has
// no epochs, epoch 0 and the log end offset.
func (l *commitLog) LastOffsetForLeaderEpoch(epoch uint64) (uint64, int64) {
	found, nextStart, ok := l.leaderEpochCache.epochEnd(epoch)
	if !ok {
		return 0, l.activeSegment().NextOffset() - 1
	}
	if nextStart == -1 {
		return found, l.activeSegment().NextOffset() - 1
	}
	return found, nextStart - 1
}

// LastLeaderEpoch returns the latest leader epoch for the log.
func (l *commitLog) LastLeaderEpoch() uint64 {
	return l.leaderEpochCache.LastLeaderEpoch()
}

func (l *commitLog) activeSegment() *segment {
	return (*segment)(atomic.LoadPointer((*unsafe.Pointer)(unsafe.Pointer(&l.vActiveSegment))))
}

func (l *commitLog) close() error {
	select {
	case <-l.closed:
		return nil
	default:
	}
	close(l.closed)
	// Segments sync their data as they close: then the HW checkpoint.
	for _, segment := range l.segments {
		if err := segment.Close(); err != nil {
			return err
		}
	}
	if l.deleted {
		return nil
	}
	return l.writeHWCheckpoint(l.hw)
}

// Close closes each log segment file and stops the background goroutine
// checkpointing the high watermark to disk.
func (l *commitLog) Close() error {
	l.checkpointMu.Lock()
	defer l.checkpointMu.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.close()
}

// Delete closes the log and removes all data associated with it from the
// filesystem.
func (l *commitLog) Delete() error {
	l.checkpointMu.Lock()
	defer l.checkpointMu.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()

	l.deleted = true
	if err := l.close(); err != nil {
		return err
	}
	return os.RemoveAll(l.Path)
}

// IsDeleted returns true if the commit log has been deleted.
func (l *commitLog) IsDeleted() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()

	return l.deleted
}

// IsClosed returns true if the commit log was closed.
func (l *commitLog) IsClosed() bool {
	select {
	case <-l.closed:
		return true
	default:
		return false
	}
}

// Truncate removes all messages from the log starting at the given offset.
func (l *commitLog) Truncate(offset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	// Truncating a closed log can't read the closed segment's index, so it
	// would replace the segment with an empty one and destroy its data.
	if l.IsClosed() {
		return ErrCommitLogClosed
	}
	// Nothing to truncate, but drop leader epochs that start at or after the
	// offset (e.g. left by messages that were discarded on recovery).
	if offset >= l.activeSegment().NextOffset() {
		return l.leaderEpochCache.ClearLatest(offset)
	}
	seg, idx := findSegment(l.segments, offset)
	if seg == nil {
		return l.leaderEpochCache.ClearLatest(offset)
	}
	if offset <= l.hw {
		// Committed messages are on every ISR member, so a replica never
		// truncates them; compaction relies on it (see commitCompacted).
		l.Logger.Warnf("Truncating log %s at offset %d, at or below its high watermark %d", l.Path, offset, l.hw)
	}
	if offset < l.truncatedBelow {
		l.truncatedBelow = offset
	}

	// Delete all following segments (readers holding one look the segments
	// up again).
	markDeleted(l.segments[idx+1:])
	deleted := 0
	for i := idx + 1; i < len(l.segments); i++ {
		if err := l.segments[i].Delete(); err != nil {
			return err
		}
		deleted++
	}

	var replace bool

	// Delete the segment if its base offset is the target offset, provided
	// it's not the first segment.
	if seg.BaseOffset == offset {
		if idx == 0 {
			replace = true
		} else {
			markDeleted([]*segment{seg})
			if err := seg.Delete(); err != nil {
				return err
			}
			deleted++
		}
	} else {
		replace = true
	}

	// Retain all preceding segments.
	segments := make([]*segment, len(l.segments)-deleted)
	for i := 0; i < idx; i++ {
		segments[i] = l.segments[i]
	}

	// Replace segment containing offset with truncated segment.
	if replace {
		// A truncated segment left by an interrupted truncation would be
		// appended to.
		if err := removeSegmentFiles(seg.path, seg.BaseOffset, truncatedSuffix); err != nil {
			return err
		}
		var (
			ss              = newSegmentScanner(seg)
			newSegment, err = seg.Truncated()
		)
		if err != nil {
			return err
		}
		for {
			ms, e, err := ss.Scan()
			if err == io.EOF {
				break
			}
			if err != nil {
				// Not the end of the segment: never install a partial
				// copy.
				newSegment.Delete() // nolint: errcheck
				return err
			}
			if ms.Offset() >= offset {
				break
			}
			if err := newSegment.WriteMessageSet(ms, []*entry{e}); err != nil {
				newSegment.Delete() // nolint: errcheck
				return err
			}
		}
		if err = newSegment.Replace(seg); err != nil {
			return err
		}
		segments[idx] = newSegment
	}
	activeSegment := segments[len(segments)-1]
	atomic.StorePointer((*unsafe.Pointer)(unsafe.Pointer(&l.vActiveSegment)),
		unsafe.Pointer(activeSegment))
	l.segments = segments
	atomic.AddUint64(&l.writeGen, 1)
	// The removed and replaced files must be durable before the leader epoch
	// checkpoint says the log ends here: if they came back after a power
	// loss, their (divergent) messages would be taken for the new epoch's.
	if err := syncDir(l.Path); err != nil {
		panic(errors.Wrap(err, "failed to make log truncation durable"))
	}
	return l.leaderEpochCache.ClearLatest(offset)
}

func (l *commitLog) Segments() []*segment {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segments
}

// NotifyLEO registers and returns a channel which is closed when messages past
// the given log end offset are added to the log. If the given offset is no
// longer the log end offset, the channel is closed immediately. Waiter is an
// opaque value that uniquely identifies the entity waiting for data.
func (l *commitLog) NotifyLEO(waiter interface{}, expectedLEO int64) <-chan struct{} {
	return l.activeSegment().WaitForLEO(waiter, expectedLEO, l.NewestOffset())
}

// SetReadonly marks the log as readonly. When in readonly mode, new messages
// cannot be added to the log with Append and committed readers will read up to
// the log end offset (LEO), if the HW allows so, and then will receive an
// ErrCommitLogReadonly error. This will unblock committed readers waiting for
// data if they are at the LEO. Readers will continue to block if the HW is
// less than the LEO. This does not affect uncommitted readers. Messages can
// still be written to the log with AppendMessageSet for reconciliation
// purposes, e.g. when replicating from another log.
func (l *commitLog) SetReadonly(readonly bool) {
	value := int32(0)
	if readonly {
		value = 1
	}
	atomic.StoreInt32(&l.readonly, value)
	if readonly {
		l.mu.Lock()
		l.notifyReadonly()
		l.mu.Unlock()
	}
}

// IsReadonly indicates if the log is in readonly mode.
func (l *commitLog) IsReadonly() bool {
	return atomic.LoadInt32(&l.readonly) == 1
}

// IsConcurrencyControlEnabled indicates if the log should check for concurrency before appending messages
func (l *commitLog) IsConcurrencyControlEnabled() bool {
	return l.Options.ConcurrencyControl
}

// checkAndPerformSplit determines if a new log segment should be rolled out
// either because the active segment is full or MaxSegmentAge has passed since
// the first message was written to it. It then performs the split if eligible,
// returning any error resulting from the split. The returned bool indicates if
// a split was performed.
func (l *commitLog) checkAndPerformSplit() (bool, error) {
	// Do this in a loop because segment splitting may fail due to a competing
	// thread performing the split at the same time. If this happens, we just
	// retry the check on the new active segment.
	for {
		activeSegment := l.activeSegment()
		if !activeSegment.CheckSplit(l.MaxSegmentAge) {
			return false, nil
		}
		// The old segment's data must be durable before a newer segment
		// exists: after a power loss, only the last segment may be
		// incomplete (see segment.recover). Callers hold appendMu, so it gets
		// no writes meanwhile; a truncation may close or replace it.
		if err := activeSegment.Sync(); err != nil {
			if errors.Cause(err) == ErrSegmentClosed {
				if l.IsClosed() {
					return false, ErrCommitLogClosed
				}
				if l.activeSegment() == activeSegment {
					// A truncation is replacing it: wait for the new one.
					time.Sleep(time.Millisecond)
				}
				continue
			}
			panic(errors.Wrap(err, "failed to sync segment before rolling"))
		}
		if err := l.split(activeSegment); err != nil {
			// ErrSegmentExists indicates another thread has already performed
			// the segment split, so reload the new active segment and check
			// again.
			if err == ErrSegmentExists {
				continue
			}
			return false, err
		}
		activeSegment.Seal()
		// Make the new segment's file durable (a later segment must not
		// survive a power loss without it).
		if err := syncDir(l.Path); err != nil {
			panic(errors.Wrap(err, "failed to sync log directory after rolling"))
		}
		return true, nil
	}
}

func (l *commitLog) split(oldActiveSegment *segment) error {
	// Under the lock: a truncation replaces the active segment and the list
	// together, and a closed log must not get a new segment.
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.IsClosed() {
		return ErrCommitLogClosed
	}
	if l.activeSegment() != oldActiveSegment {
		return ErrSegmentExists
	}
	offset := l.NewestOffset() + 1
	l.Logger.Debugf("Appending new log segment for %s with base offset %d", l.Path, offset)
	newSeg, err := newSegment(l.Path, offset, l.MaxSegmentBytes, true, "")
	if err != nil {
		return err
	}
	// The active segment can't change meanwhile (it's replaced under mu).
	atomic.StorePointer((*unsafe.Pointer)(unsafe.Pointer(&l.vActiveSegment)), unsafe.Pointer(newSeg))
	// Copy on write: readers search the list without the lock.
	segments := make([]*segment, 0, len(l.segments)+1)
	l.segments = append(append(segments, l.segments...), newSeg)
	return nil
}

// rollIfDue rolls a new segment if the active one is due (by age), not while
// an append is writing to it (see Append). It reports whether it rolled.
func (l *commitLog) rollIfDue() (bool, error) {
	l.appendMu.Lock()
	defer l.appendMu.Unlock()
	return l.checkAndPerformSplit()
}

func (l *commitLog) cleanerLoop() {
	ticker := time.NewTicker(l.CleanerInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
		case <-l.closed:
			return
		}

		// Check to see if the active segment should be split.
		split, err := l.rollIfDue()
		if err != nil {
			if !l.IsClosed() {
				l.Logger.Errorf("Failed to split log %s: %v", l.Path, err)
			}
			continue
		}

		// If we rolled a new segment, we don't need to run the cleaner since
		// it already ran.
		if split {
			continue
		}

		if err := l.Clean(); err != nil && !l.IsClosed() {
			l.Logger.Errorf("Failed to clean log %s: %v", l.Path, err)
		}
	}
}

// errCompactionAborted stops a compaction run whose key map may no longer
// match the log (see commitCompacted).
var errCompactionAborted = errors.New("compaction aborted: log truncated below its high watermark")

// Clean applies retention and compaction rules against the log, if applicable.
//
// Retention changes the segment list under the log lock. Compaction scans and
// rewrites segments without it, then installs each rewritten segment under the
// lock (renames and reopening its index) only if the log is still open, the
// segment is still in the log unchanged since it was scanned and isn't the
// last, and no truncation reached the HW the run uses (see commitCompacted).
// So concurrent truncations, closes and deletions are never undone, and they
// wait at most for one segment to be installed.
func (l *commitLog) Clean() error {
	l.cleanMu.Lock()
	defer l.cleanMu.Unlock()

	if err := l.applyRetention(); err != nil {
		return err
	}
	if !l.Compact {
		return nil
	}

	l.mu.Lock()
	if l.IsClosed() {
		l.mu.Unlock()
		return ErrCommitLogClosed
	}
	var (
		segments = l.segments
		hw       = l.hw
	)
	l.truncatedBelow = math.MaxInt64
	l.mu.Unlock()

	_, err := l.compactCleaner.compactWith(hw, segments, l.isCompactable,
		func(old, cleaned *segment, scanned int64) (*segment, error) {
			if l.compactHook != nil {
				l.compactHook()
			}
			return l.commitCompacted(old, cleaned, hw, scanned)
		})
	if errors.Cause(err) == errCompactionAborted {
		l.Logger.Debugf("Stopped compacting log %s: truncated below its high watermark", l.Path)
		return nil
	}
	return err
}

// applyRetention deletes the segments the retention policy doesn't keep.
func (l *commitLog) applyRetention() error {
	l.mu.Lock()
	if l.IsClosed() {
		l.mu.Unlock()
		return ErrCommitLogClosed
	}
	kept, toDelete := l.deleteCleaner.plan(l.segments)
	if len(toDelete) == 0 {
		l.mu.Unlock()
		return nil
	}
	markDeleted(toDelete)
	l.segments = append([]*segment(nil), kept...)
	err := l.clearEarliestEpochs()
	l.mu.Unlock()

	// They're out of the log: delete the files without holding the lock.
	if derr := l.deleteCleaner.deleteSegments(toDelete); derr != nil && err == nil {
		err = derr
	}
	return err
}

// commitCompacted installs a compacted segment in place of the original one
// (empty: the original is removed), unless the log was closed, the original is
// no longer one of its segments other than the last (truncated away, replaced,
// or now active), it changed since it was scanned (a truncation made it
// active again and it took appends before rolling), or a truncation since the
// compaction run started reached the run's HW (its key map may then keep
// superseded messages or drop latest ones). The cleaned segment is deleted if
// it isn't installed.
func (l *commitLog) commitCompacted(old, cleaned *segment, hw, scanned int64) (*segment, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.IsClosed() {
		cleaned.Delete() // nolint: errcheck
		return nil, ErrCommitLogClosed
	}
	idx := l.indexOf(old)
	if l.truncatedBelow <= hw || idx < 0 || idx == len(l.segments)-1 || old.Position() != scanned {
		cleaned.Delete() // nolint: errcheck
		if l.truncatedBelow <= hw {
			return nil, errCompactionAborted
		}
		return old, nil // Skip this segment
	}

	// Copy on write: readers search the list without the lock.
	segments := make([]*segment, 0, len(l.segments))
	segments = append(segments, l.segments[:idx]...)
	installed, err := replaceSegment(old, cleaned, scanned)
	if err != nil {
		return nil, err
	}
	if installed != nil {
		segments = append(segments, installed)
	}
	segments = append(segments, l.segments[idx+1:]...)
	l.segments = segments
	if idx == 0 {
		return installed, l.clearEarliestEpochs()
	}
	return installed, nil
}

// isCompactable reports whether the segment is still one of the log's
// segments other than the last (not truncated away, nor now active).
func (l *commitLog) isCompactable(seg *segment) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	idx := l.indexOf(seg)
	return idx >= 0 && idx < len(l.segments)-1
}

// indexOf returns the index of the segment in the log's segments, or -1. Must
// hold mu.
func (l *commitLog) indexOf(seg *segment) int {
	i := sort.Search(len(l.segments), func(i int) bool { return l.segments[i].BaseOffset >= seg.BaseOffset })
	if i < len(l.segments) && l.segments[i] == seg {
		return i
	}
	return -1
}

// clearEarliestEpochs drops leader epochs that only covered deleted segments.
// Epoch start offsets otherwise stay where they were written: compaction
// removes messages but not epochs, and must not move an epoch's start to its
// first surviving message (followers truncate against these offsets; a
// replica that fetches the compacted range assigns the epoch at the gap's
// start, see append). Must hold mu.
func (l *commitLog) clearEarliestEpochs() error {
	return l.leaderEpochCache.ClearEarliest(l.segments[0].BaseOffset)
}

// flushLoop periodically makes the log durable (see flush), every
// FlushInterval if set and shorter than HWCheckpointInterval.
func (l *commitLog) flushLoop() {
	interval := l.HWCheckpointInterval
	if l.FlushInterval > 0 && l.FlushInterval < interval {
		interval = l.FlushInterval
	}
	// Logs opened together (e.g. at startup) don't flush in phase.
	select {
	case <-time.After(time.Duration(rand.Int63n(int64(interval)))):
	case <-l.closed:
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := l.flush(); err != nil {
			panic(errors.Wrap(err, "failed to flush log"))
		}
		select {
		case <-ticker.C:
		case <-l.closed:
			return
		}
	}
}

// flush syncs the active segment's log if it was written since the last
// flush, then checkpoints the HW if it changed since the last checkpoint. The
// sync holds no log or segment lock (appends, reads and HW updates go on
// meanwhile).
func (l *commitLog) flush() error {
	l.checkpointMu.Lock()
	defer l.checkpointMu.Unlock()
	l.mu.RLock()
	if l.IsClosed() {
		l.mu.RUnlock()
		return nil
	}
	var (
		hw      = l.hw
		segment = l.activeSegment()
		gen     = atomic.LoadUint64(&l.writeGen)
	)
	l.mu.RUnlock()
	if gen != l.syncedGen {
		if err := segment.SyncLog(); err != nil {
			if errors.Cause(err) == ErrSegmentClosed {
				return nil // Rolled (synced) or replaced meanwhile: next time
			}
			return err
		}
		l.syncedGen = gen
	}
	if hw != l.checkpointedHW {
		return l.writeHWCheckpoint(hw)
	}
	return nil
}

// writeHWCheckpoint writes the given HW to the checkpoint file. A lower one is
// made durable right away (directory sync): an older, higher one surviving a
// power loss could count messages as committed that aren't. Must hold
// checkpointMu.
func (l *commitLog) writeHWCheckpoint(hw int64) error {
	file := filepath.Join(l.Path, hwFileName)
	fsOp("checkpoint", file)
	if err := atomic_file.WriteFile(file, strings.NewReader(strconv.FormatInt(hw, 10))); err != nil {
		return err
	}
	if hw < l.checkpointedHW {
		if err := syncDir(l.Path); err != nil {
			return err
		}
	}
	l.checkpointedHW = hw
	return nil
}

// CheckpointHW writes the current high watermark to disk now, rather than
// waiting for the periodic checkpoint. It returns ErrCommitLogClosed if the log
// is closed.
func (l *commitLog) CheckpointHW() error {
	l.checkpointMu.Lock()
	defer l.checkpointMu.Unlock()
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.IsClosed() {
		return ErrCommitLogClosed
	}
	return l.writeHWCheckpoint(l.hw)
}
