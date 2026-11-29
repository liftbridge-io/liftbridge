package commitlog

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// recoveryLog creates a log in a temp dir, appends messages with the given
// leader epochs (one message each), closes it, and returns its directory. The
// returned files can then be edited to simulate crash states before reopening.
func recoveryLog(t *testing.T, maxSegmentBytes int64, epochs ...uint64) string {
	dir := testDir(t)
	l, err := New(Options{Path: dir, MaxSegmentBytes: maxSegmentBytes})
	require.NoError(t, err)
	for i, epoch := range epochs {
		_, err := l.Append([]*Message{{
			Value:       []byte("value-" + strconv.Itoa(i)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: epoch,
		}})
		require.NoError(t, err)
	}
	require.NoError(t, l.Close())
	return dir
}

// testDir returns a temp dir removed when the test ends, after cleanups
// registered later (e.g. closing logs opened in it) have run.
func testDir(t *testing.T) string {
	dir := tempDir(t)
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func reopen(t *testing.T, dir string, maxSegmentBytes int64) *commitLog {
	l, err := New(Options{Path: dir, MaxSegmentBytes: maxSegmentBytes})
	require.NoError(t, err)
	t.Cleanup(func() { l.Close() })
	return l.(*commitLog)
}

func segmentFiles(t *testing.T, dir string) (logs, indexes []string) {
	logs, err := filepath.Glob(filepath.Join(dir, "*"+logSuffix))
	require.NoError(t, err)
	indexes, err = filepath.Glob(filepath.Join(dir, "*"+indexSuffix))
	require.NoError(t, err)
	return logs, indexes
}

// markUnclean extends an index file with zeroed room past its entries, the
// state a crash leaves (Close and Seal shrink the index; a live one is
// preallocated).
func markUnclean(t *testing.T, indexPath string) {
	truncateFile(t, indexPath, fileSize(t, indexPath)+100*entryWidth)
}

func fileSize(t *testing.T, path string) int64 {
	info, err := os.Stat(path)
	require.NoError(t, err)
	return info.Size()
}

func truncateFile(t *testing.T, path string, size int64) {
	require.NoError(t, os.Truncate(path, size))
}

// readAllOffsets reads every message from the log and returns their offsets,
// failing on a duplicate or out-of-order offset.
func readAllOffsets(t *testing.T, l *commitLog) []int64 {
	var offsets []int64
	for _, seg := range l.Segments() {
		ss := newSegmentScanner(seg)
		for ms, _, err := ss.Scan(); err == nil; ms, _, err = ss.Scan() {
			if n := len(offsets); n > 0 {
				require.Greater(t, ms.Offset(), offsets[n-1], "duplicate or out-of-order offset")
			}
			offsets = append(offsets, ms.Offset())
		}
	}
	return offsets
}

func appendOne(t *testing.T, l *commitLog, epoch uint64) int64 {
	offsets, err := l.Append([]*Message{{
		Value: []byte("next"), Timestamp: time.Now().UnixNano(), LeaderEpoch: epoch,
	}})
	require.NoError(t, err)
	return offsets[0]
}

// A message set written to the log but not to the index (the process died in
// between) is recovered: indexed, and the next append gets the next offset
// instead of duplicating it.
func TestRecoverUnindexedMessage(t *testing.T) {
	dir := recoveryLog(t, 1024*1024, 1, 1, 1, 1, 1)
	_, indexes := segmentFiles(t, dir)
	truncateFile(t, indexes[0], fileSize(t, indexes[0])-entryWidth)

	markUnclean(t, indexes[0])
	l := reopen(t, dir, 1024*1024)
	require.Equal(t, int64(4), l.NewestOffset())
	require.Equal(t, int64(5), appendOne(t, l, 1))
	require.Equal(t, []int64{0, 1, 2, 3, 4, 5}, readAllOffsets(t, l))
}

// A partially written message set at the end is truncated away, for every
// possible cut point, and the next append reuses its offset exactly once.
func TestRecoverPartialMessageEveryCut(t *testing.T) {
	base := recoveryLog(t, 1024*1024, 1, 1, 1, 1)
	logs, _ := segmentFiles(t, base)
	full := fileSize(t, logs[0])
	data, err := os.ReadFile(logs[0])
	require.NoError(t, err)
	// Size of the last message set.
	l := reopen(t, base, 1024*1024)
	segs := l.Segments()
	e, err := segs[0].findEntry(3)
	require.NoError(t, err)
	lastSize := int64(e.Size)
	require.NoError(t, l.Close())

	for cut := int64(1); cut < lastSize; cut++ {
		t.Run(fmt.Sprintf("cut%d", cut), func(t *testing.T) {
			dir := testDir(t)
			require.NoError(t, os.WriteFile(filepath.Join(dir, filepath.Base(logs[0])),
				data[:full-lastSize+cut], 0o644))
			// Index has entries for messages 0..2 only (the process died
			// writing message 3).
			l := reopenFromRawLog(t, dir, base, 3)
			require.Equal(t, int64(2), l.NewestOffset())
			require.Equal(t, full-lastSize, fileSize(t, filepath.Join(dir, filepath.Base(logs[0]))))
			require.Equal(t, int64(3), appendOne(t, l, 1))
			require.Equal(t, []int64{0, 1, 2, 3}, readAllOffsets(t, l))
		})
	}
}

// reopenFromRawLog copies the index of the log in src into dir, keeping only
// its first n entries, and opens the log in dir.
func reopenFromRawLog(t *testing.T, dir, src string, n int64) *commitLog {
	_, indexes := segmentFiles(t, src)
	idx, err := os.ReadFile(indexes[0])
	require.NoError(t, err)
	path := filepath.Join(dir, filepath.Base(indexes[0]))
	require.NoError(t, os.WriteFile(path, idx[:n*entryWidth], 0o644))
	markUnclean(t, path)
	return reopen(t, dir, 1024*1024)
}

// A torn last index entry (only part of its 20 bytes written) isn't trusted:
// the index is rebuilt from the log and nothing is lost or duplicated.
func TestRecoverTornIndexEntry(t *testing.T) {
	for _, tc := range []struct {
		name        string
		start, stop int // bytes of the last entry to zero
	}{
		{"PositionAndSizeMissing", offsetWidth + timestampWidth, entryWidth},
		{"OffsetAndTimestampMissing", 0, offsetWidth + timestampWidth},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := recoveryLog(t, 1024*1024, 1, 1, 1, 1)
			_, indexes := segmentFiles(t, dir)
			idx, err := os.ReadFile(indexes[0])
			require.NoError(t, err)
			last := len(idx) - entryWidth
			for i := last + tc.start; i < last+tc.stop; i++ {
				idx[i] = 0
			}
			require.NoError(t, os.WriteFile(indexes[0], idx, 0o644))

			l := reopen(t, dir, 1024*1024)
			require.Equal(t, int64(3), l.NewestOffset())
			require.Equal(t, int64(4), appendOne(t, l, 1))
			require.Equal(t, []int64{0, 1, 2, 3, 4}, readAllOffsets(t, l))
		})
	}
}

// Garbage in the middle of the index of the active segment is detected by the
// chain check and the index is rebuilt.
func TestRecoverGarbageIndexEntry(t *testing.T) {
	dir := recoveryLog(t, 1024*1024, 1, 1, 1, 1)
	_, indexes := segmentFiles(t, dir)
	idx, err := os.ReadFile(indexes[0])
	require.NoError(t, err)
	for i := entryWidth; i < 2*entryWidth; i++ {
		idx[i] = 0x7f
	}
	require.NoError(t, os.WriteFile(indexes[0], idx, 0o644))

	markUnclean(t, indexes[0])
	l := reopen(t, dir, 1024*1024)
	require.Equal(t, []int64{0, 1, 2, 3}, readAllOffsets(t, l))
	require.Equal(t, int64(4), appendOne(t, l, 1))
}

// A zero-filled tail (file length persisted, data not) is truncated away.
func TestRecoverZeroTail(t *testing.T) {
	dir := recoveryLog(t, 1024*1024, 1, 1, 1)
	logs, indexes := segmentFiles(t, dir)
	size := fileSize(t, logs[0])
	truncateFile(t, logs[0], size+500)

	markUnclean(t, indexes[0])
	l := reopen(t, dir, 1024*1024)
	require.Equal(t, size, fileSize(t, logs[0]))
	require.Equal(t, int64(3), appendOne(t, l, 1))
	require.Equal(t, []int64{0, 1, 2, 3}, readAllOffsets(t, l))
}

// A message larger than the segment size limit is legal and survives
// recovery.
func TestRecoverMessageLargerThanSegment(t *testing.T) {
	dir := testDir(t)
	l, err := New(Options{Path: dir, MaxSegmentBytes: 64})
	require.NoError(t, err)
	big := make([]byte, 1000)
	_, err = l.Append([]*Message{{Value: big, Timestamp: time.Now().UnixNano(), LeaderEpoch: 1}})
	require.NoError(t, err)
	require.NoError(t, l.Close())

	cl := reopen(t, dir, 64)
	require.Equal(t, int64(0), cl.NewestOffset())
	require.Equal(t, []int64{0}, readAllOffsets(t, cl))
}

// A segment that isn't the last one (so it can't have a torn tail) with
// invalid data past its index is corrupt: opening fails and nothing is
// truncated or deleted.
func TestRecoverCorruptSealedSegmentRefusesToOpen(t *testing.T) {
	dir := recoveryLog(t, 150, 1, 1, 1, 1, 1, 1, 1, 1)
	logs, indexes := segmentFiles(t, dir)
	require.Greater(t, len(logs), 1)
	// Drop the first segment's last index entry and corrupt that message's
	// body, so its data past the index is invalid.
	truncateFile(t, indexes[0], fileSize(t, indexes[0])-entryWidth)
	data, err := os.ReadFile(logs[0])
	require.NoError(t, err)
	data[len(data)-1] ^= 0xff
	require.NoError(t, os.WriteFile(logs[0], data, 0o644))
	sizes := map[string]int64{}
	for _, f := range logs {
		sizes[f] = fileSize(t, f)
	}

	_, err = New(Options{Path: dir, MaxSegmentBytes: 150})
	require.Error(t, err)
	require.ErrorIs(t, err, errSegmentCorrupt)
	for _, f := range logs {
		require.Equal(t, sizes[f], fileSize(t, f), "segment %s modified", f)
	}
}

// A segment that isn't the last one whose index was lost, on top of damaged
// data, is refused rather than truncated (its later segments would no longer
// follow it).
func TestRecoverLostIndexOnDamagedMiddleSegmentRefusesToOpen(t *testing.T) {
	dir := recoveryLog(t, 150, 1, 1, 1, 1, 1, 1, 1, 1)
	logs, indexes := segmentFiles(t, dir)
	require.Greater(t, len(logs), 2)
	require.NoError(t, os.Remove(indexes[0]))
	data, err := os.ReadFile(logs[0])
	require.NoError(t, err)
	data[msgSetHeaderLen+6] ^= 0xff
	require.NoError(t, os.WriteFile(logs[0], data, 0o644))

	_, err = New(Options{Path: dir, MaxSegmentBytes: 150})
	require.ErrorIs(t, err, errSegmentCorrupt)
	remaining, _ := segmentFiles(t, dir)
	require.Len(t, remaining, len(logs), "segments deleted")
}

// A segment that isn't the last one whose index was lost but whose data is
// intact gets its index rebuilt.
func TestRecoverLostIndexOnIntactMiddleSegment(t *testing.T) {
	dir := recoveryLog(t, 150, 1, 1, 1, 1, 1, 1, 1, 1)
	_, indexes := segmentFiles(t, dir)
	require.NoError(t, os.Remove(indexes[0]))

	l := reopen(t, dir, 150)
	require.Equal(t, []int64{0, 1, 2, 3, 4, 5, 6, 7}, readAllOffsets(t, l))
}

// After recovery discards data, a checkpointed HW past the new end of the log
// is lowered; without discarding, it's kept (followers can be ahead).
func TestRecoverLowersHWOnlyAfterTruncation(t *testing.T) {
	dir := testDir(t)
	l, err := New(Options{Path: dir, MaxSegmentBytes: 1024 * 1024})
	require.NoError(t, err)
	for i := 0; i < 3; i++ {
		_, err := l.Append([]*Message{{Value: []byte("v"), Timestamp: time.Now().UnixNano(), LeaderEpoch: 1}})
		require.NoError(t, err)
	}
	l.SetHighWatermark(2)
	require.NoError(t, l.Close())
	logs, indexes := segmentFiles(t, dir)
	truncateFile(t, logs[0], fileSize(t, logs[0])-5)
	markUnclean(t, indexes[0])

	cl := reopen(t, dir, 1024*1024)
	require.Equal(t, int64(1), cl.NewestOffset())
	require.Equal(t, int64(1), cl.HighWatermark())
	// The lowered HW was persisted.
	hw, err := os.ReadFile(filepath.Join(dir, hwFileName))
	require.NoError(t, err)
	require.Equal(t, "1", string(hw))

	// Without truncation, a HW past the log end is kept.
	cl.SetHighWatermark(10)
	require.NoError(t, cl.Close())
	cl = reopen(t, dir, 1024*1024)
	require.Equal(t, int64(10), cl.HighWatermark())
}

// Leader epochs present in the log but missing from the epoch checkpoint are
// recovered at their first offsets.
func TestRecoverMissingLeaderEpochs(t *testing.T) {
	dir := recoveryLog(t, 150, 1, 1, 3, 3, 3, 7, 7, 9)
	require.NoError(t, os.Remove(filepath.Join(dir, leaderEpochFileName)))

	l := reopen(t, dir, 150)
	require.Equal(t, uint64(9), l.LastLeaderEpoch())
	// Inclusive last offsets per epoch follow the replicated convention:
	// the start of the next epoch.
	require.Equal(t, int64(2), l.LastOffsetForLeaderEpoch(1))
	require.Equal(t, int64(5), l.LastOffsetForLeaderEpoch(3))
	require.Equal(t, int64(7), l.LastOffsetForLeaderEpoch(7))
}

// Temporary segments left by an interrupted truncation or compaction are
// removed on open.
func TestRecoverRemovesTempSegments(t *testing.T) {
	dir := recoveryLog(t, 1024*1024, 1, 1)
	for _, suffix := range []string{logSuffix + truncatedSuffix, indexSuffix + truncatedSuffix,
		logSuffix + cleanedSuffix, indexSuffix + cleanedSuffix} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf(fileFormat, 0, suffix)),
			[]byte("stale"), 0o644))
	}
	reopen(t, dir, 1024*1024)
	for _, suffix := range []string{truncatedSuffix, cleanedSuffix} {
		matches, err := filepath.Glob(filepath.Join(dir, "*"+suffix))
		require.NoError(t, err)
		require.Empty(t, matches)
	}
}

// Healthy logs are opened without changes.
func TestRecoverHealthyLogUnchanged(t *testing.T) {
	dir := recoveryLog(t, 150, 1, 1, 2, 2, 2, 2, 3, 3)
	logs, _ := segmentFiles(t, dir)
	sizes := map[string]int64{}
	for _, f := range logs {
		sizes[f] = fileSize(t, f)
	}
	l := reopen(t, dir, 150)
	require.Equal(t, int64(7), l.NewestOffset())
	for _, f := range logs {
		require.Equal(t, sizes[f], fileSize(t, f))
	}
	require.Equal(t, []int64{0, 1, 2, 3, 4, 5, 6, 7}, readAllOffsets(t, l))
}

// An un-indexed message set at the end whose CRC doesn't match is truncated
// away rather than indexed.
func TestRecoverCorruptTailTruncated(t *testing.T) {
	dir := recoveryLog(t, 1024*1024, 1, 1, 1)
	logs, indexes := segmentFiles(t, dir)
	truncateFile(t, indexes[0], fileSize(t, indexes[0])-entryWidth)
	data, err := os.ReadFile(logs[0])
	require.NoError(t, err)
	data[len(data)-1] ^= 0xff
	require.NoError(t, os.WriteFile(logs[0], data, 0o644))

	markUnclean(t, indexes[0])
	l := reopen(t, dir, 1024*1024)
	require.Equal(t, int64(1), l.NewestOffset())
	require.Equal(t, int64(2), appendOne(t, l, 1))
	require.Equal(t, []int64{0, 1, 2}, readAllOffsets(t, l))
}

// An index that is internally consistent but describes different log
// contents (e.g. a crash between the two renames of a segment replacement) is
// detected by checking the last entry against the log, and rebuilt, rather
// than trusted (which would scan from a wrong position and truncate valid
// data).
func TestRecoverIndexFromDifferentLog(t *testing.T) {
	dir := testDir(t)
	other := testDir(t)
	for _, d := range []struct {
		path  string
		value []byte
	}{{dir, make([]byte, 100)}, {other, make([]byte, 10)}} {
		l, err := New(Options{Path: d.path, MaxSegmentBytes: 1024 * 1024})
		require.NoError(t, err)
		for i := 0; i < 4; i++ {
			_, err := l.Append([]*Message{{Value: d.value, Timestamp: time.Now().UnixNano(), LeaderEpoch: 1}})
			require.NoError(t, err)
		}
		require.NoError(t, l.Close())
	}
	_, indexes := segmentFiles(t, dir)
	_, otherIndexes := segmentFiles(t, other)
	idx, err := os.ReadFile(otherIndexes[0])
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(indexes[0], idx, 0o644))
	logs, _ := segmentFiles(t, dir)
	size := fileSize(t, logs[0])

	l := reopen(t, dir, 1024*1024)
	require.Equal(t, size, fileSize(t, logs[0]), "valid data truncated")
	require.Equal(t, []int64{0, 1, 2, 3}, readAllOffsets(t, l))
}

// A duplicate of the last message set past the end of the index (same offset
// again: the shape of the original bug) isn't indexed: offsets after a
// verified entry must be contiguous.
func TestRecoverDuplicateOffsetTail(t *testing.T) {
	dir := recoveryLog(t, 1024*1024, 1, 1, 1)
	logs, indexes := segmentFiles(t, dir)
	data, err := os.ReadFile(logs[0])
	require.NoError(t, err)
	l := reopen(t, dir, 1024*1024)
	e, err := l.Segments()[0].findEntry(2)
	require.NoError(t, err)
	last := data[e.Position : e.Position+int64(e.Size)]
	require.NoError(t, l.Close())
	require.NoError(t, os.WriteFile(logs[0], append(data, last...), 0o644))
	markUnclean(t, indexes[0])

	l = reopen(t, dir, 1024*1024)
	require.Equal(t, int64(len(data)), fileSize(t, logs[0]))
	require.Equal(t, []int64{0, 1, 2}, readAllOffsets(t, l))
	require.Equal(t, int64(3), appendOne(t, l, 1))
}

// A tiny "message" whose CRC field and body are zeros passes a CRC check (the
// CRC of nothing is zero) but is shorter than any encoded message: rejected.
func TestRecoverTinyMessageRejected(t *testing.T) {
	dir := recoveryLog(t, 1024*1024, 1, 1)
	logs, indexes := segmentFiles(t, dir)
	data, err := os.ReadFile(logs[0])
	require.NoError(t, err)
	header := make([]byte, msgSetHeaderLen)
	encoding.PutUint64(header[offsetPos:], 2)
	encoding.PutUint64(header[leaderEpochPos:], 1)
	encoding.PutUint32(header[sizePos:], 4)
	tiny := append(header, 0, 0, 0, 0)
	require.NoError(t, os.WriteFile(logs[0], append(data, tiny...), 0o644))

	markUnclean(t, indexes[0])
	l := reopen(t, dir, 1024*1024)
	require.Equal(t, int64(len(data)), fileSize(t, logs[0]))
	require.Equal(t, int64(1), l.NewestOffset())
}

// copyDir copies the files of a live (not closed) log, giving the on-disk
// state a crash would leave: a preallocated index with room past its entries.
func copyDir(t *testing.T, src string) string {
	dst := testDir(t)
	files, err := os.ReadDir(src)
	require.NoError(t, err)
	for _, f := range files {
		data, err := os.ReadFile(filepath.Join(src, f.Name()))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dst, f.Name()), data, 0o644))
	}
	return dst
}

// Recovery from the state a crash actually leaves (log copied while open:
// preallocated index), including stale bytes past the index entries and a
// second recovery without a clean close in between.
func TestRecoverLiveLogCopy(t *testing.T) {
	live := testDir(t)
	l, err := New(Options{Path: live, MaxSegmentBytes: 1024 * 1024})
	require.NoError(t, err)
	t.Cleanup(func() { l.Close() })
	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{Value: []byte("value"), Timestamp: time.Now().UnixNano(), LeaderEpoch: 1}})
		require.NoError(t, err)
	}
	cl := l.(*commitLog)
	e, err := cl.Segments()[0].findEntry(4)
	require.NoError(t, err)

	dir := copyDir(t, live)
	logs, indexes := segmentFiles(t, dir)
	require.Greater(t, fileSize(t, indexes[0]), int64(5*entryWidth), "index not preallocated")
	// Torn tail: the last message without its index entry, half of a
	// duplicate after it. Plus stale bytes far past the index entries.
	data, err := os.ReadFile(logs[0])
	require.NoError(t, err)
	last := data[e.Position : e.Position+int64(e.Size)]
	require.NoError(t, os.WriteFile(logs[0], append(data, last[:len(last)/2]...), 0o644))
	idx, err := os.ReadFile(indexes[0])
	require.NoError(t, err)
	clear(idx[4*entryWidth : 5*entryWidth])
	for i := len(idx) - 100; i < len(idx)-80; i++ {
		idx[i] = 0x5a
	}
	require.NoError(t, os.WriteFile(indexes[0], idx, 0o644))

	r := reopen(t, dir, 1024*1024)
	require.Equal(t, []int64{0, 1, 2, 3, 4}, readAllOffsets(t, r))
	require.Equal(t, int64(len(data)), fileSize(t, logs[0]))
	// Stale index bytes were cleared.
	idx, err = os.ReadFile(indexes[0])
	require.NoError(t, err)
	for i := 5 * entryWidth; i < len(idx); i++ {
		require.Zero(t, idx[i], "stale index byte at %d", i)
	}
	require.Equal(t, int64(5), appendOne(t, r, 1))

	// Crash again (copy without closing) and recover again.
	again := copyDir(t, dir)
	r2 := reopen(t, again, 1024*1024)
	require.Equal(t, []int64{0, 1, 2, 3, 4, 5}, readAllOffsets(t, r2))
}

// A cleanly closed last segment whose index is detected as corrupt when
// opened (and rebuilt, creating a preallocated index) is still treated as
// closed cleanly: damaged data in it is refused, not truncated.
func TestRecoverCorruptIndexOnCleanSegmentWithDamage(t *testing.T) {
	dir := recoveryLog(t, 150, 1, 1, 1, 1, 1, 1, 1, 1)
	logs, indexes := segmentFiles(t, dir)
	lastLog, lastIndex := logs[len(logs)-1], indexes[len(indexes)-1]
	// An index entry with a relative offset below the base makes
	// InitializePosition report the index corrupt.
	idx, err := os.ReadFile(lastIndex)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(idx), entryWidth)
	encoding.PutUint32(idx[len(idx)-entryWidth:], uint32(0xffffffff))
	require.NoError(t, os.WriteFile(lastIndex, idx, 0o644))
	data, err := os.ReadFile(lastLog)
	require.NoError(t, err)
	data[len(data)-1] ^= 0xff
	require.NoError(t, os.WriteFile(lastLog, data, 0o644))
	size := fileSize(t, lastLog)

	_, err = New(Options{Path: dir, MaxSegmentBytes: 150})
	require.ErrorIs(t, err, errSegmentCorrupt)
	require.Equal(t, size, fileSize(t, lastLog))
}

// A torn write during the first append after a reopen (or a segment
// replacement): the index was shrunk on close and only grows after the log
// write, so the segment looks cleanly closed. The partial message past its
// verified index is truncated, not treated as corruption.
func TestRecoverTornFirstAppendAfterReopen(t *testing.T) {
	dir := recoveryLog(t, 1024*1024, 1, 1, 1)
	logs, _ := segmentFiles(t, dir)
	size := fileSize(t, logs[0])
	data, err := os.ReadFile(logs[0])
	require.NoError(t, err)
	// Half of a copy of the first message set, appended without an index
	// entry and without growing the (shrunk) index.
	require.NoError(t, os.WriteFile(logs[0], append(data, data[:40]...), 0o644))

	l := reopen(t, dir, 1024*1024)
	require.Equal(t, size, fileSize(t, logs[0]))
	require.Equal(t, int64(3), appendOne(t, l, 1))
	require.Equal(t, []int64{0, 1, 2, 3}, readAllOffsets(t, l))
}

// A cleanly closed last segment whose index doesn't match its log (so it's
// rebuilt) and whose log is damaged is corrupt: refused, not truncated.
func TestRecoverMismatchedIndexOnCleanSegmentWithDamage(t *testing.T) {
	dir := testDir(t)
	other := testDir(t)
	for _, d := range []struct {
		path  string
		value []byte
	}{{dir, make([]byte, 100)}, {other, make([]byte, 10)}} {
		l, err := New(Options{Path: d.path, MaxSegmentBytes: 1024 * 1024})
		require.NoError(t, err)
		for i := 0; i < 4; i++ {
			_, err := l.Append([]*Message{{Value: d.value, Timestamp: time.Now().UnixNano(), LeaderEpoch: 1}})
			require.NoError(t, err)
		}
		require.NoError(t, l.Close())
	}
	logs, indexes := segmentFiles(t, dir)
	_, otherIndexes := segmentFiles(t, other)
	idx, err := os.ReadFile(otherIndexes[0])
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(indexes[0], idx, 0o644))
	data, err := os.ReadFile(logs[0])
	require.NoError(t, err)
	data[len(data)-1] ^= 0xff
	require.NoError(t, os.WriteFile(logs[0], data, 0o644))
	size := fileSize(t, logs[0])

	_, err = New(Options{Path: dir, MaxSegmentBytes: 1024 * 1024})
	require.ErrorIs(t, err, errSegmentCorrupt)
	require.Equal(t, size, fileSize(t, logs[0]))
}
