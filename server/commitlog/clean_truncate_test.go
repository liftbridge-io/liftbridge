package commitlog

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

var cleanTestEntries = []keyValue{
	{[]byte("foo"), []byte("first")},
	{[]byte("bar"), []byte("first")},
	{[]byte("foo"), []byte("second")},
	{[]byte("foo"), []byte("third")},
	{[]byte("bar"), []byte("second")},
	{[]byte("baz"), []byte("first")},
	{[]byte("baz"), []byte("second")},
	{[]byte("qux"), []byte("first")},
	{[]byte("foo"), []byte("fourth")},
	{[]byte("baz"), []byte("third")},
}

// readAll returns the log's messages by offset.
func readAll(t *testing.T, l CommitLog) map[int64]string {
	msgs := make(map[int64]string)
	newest := l.NewestOffset()
	if newest < 0 {
		return msgs
	}
	r, err := l.NewReader(0, true)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	headers := make([]byte, 28)
	for {
		msg, offset, _, _, err := r.ReadMessage(ctx, headers)
		require.NoError(t, err)
		msgs[offset] = string(msg.Key()) + "=" + string(msg.Value())
		if offset >= newest {
			return msgs
		}
	}
}

func cleanTestOptions(path string) Options {
	return Options{
		Path:            path,
		MaxSegmentBytes: 100,
		Compact:         true,
		CleanerInterval: time.Hour,
	}
}

// requireConsistent checks the active segment is the last one and the log
// ends at newest.
func requireConsistent(t *testing.T, l *commitLog, newest int64) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	require.Same(t, l.segments[len(l.segments)-1], l.activeSegment())
	require.Equal(t, newest, l.NewestOffset())
}

// Ensure a truncation at or below the HW while compacting stops the run: its
// key map would otherwise drop older versions of keys whose latest version the
// truncation removed. Nothing compacted is installed, and the truncation
// stands.
func TestCleanTruncateBelowHWAbortsCompaction(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	var l *commitLog
	truncated := false
	opts := cleanTestOptions(path)
	opts.compactHook = func() {
		if !truncated {
			truncated = true
			require.NoError(t, l.Truncate(6))
		}
	}
	cl, err := New(opts)
	require.NoError(t, err)
	l = cl.(*commitLog)
	defer l.Close()
	appendToLog(t, l, cleanTestEntries, true)
	before := readAll(t, l)

	require.NoError(t, l.Clean())
	require.True(t, truncated)
	requireConsistent(t, l, 5)
	after := readAll(t, l)
	require.Len(t, after, 6)
	for offset := int64(0); offset < 6; offset++ {
		require.Equal(t, before[offset], after[offset])
	}
}

// Ensure a truncation above the HW while compacting doesn't stop the run:
// segments it removed are skipped, the others are compacted, and the
// truncation stands.
func TestCleanTruncateAboveHWContinuesCompaction(t *testing.T) {
	// Reference: the same log compacted without truncation.
	refPath := tempDir(t)
	defer remove(t, refPath)
	ref, cleanup := setupWithOptions(t, cleanTestOptions(refPath))
	defer cleanup()
	appendToLog(t, ref, cleanTestEntries, false)
	ref.SetHighWatermark(5)
	require.NoError(t, ref.Clean())
	want := make(map[int64]string)
	for offset, msg := range readAll(t, ref) {
		if offset < 6 {
			want[offset] = msg
		}
	}

	path := tempDir(t)
	defer remove(t, path)
	var l *commitLog
	truncated := false
	opts := cleanTestOptions(path)
	opts.compactHook = func() {
		if !truncated {
			truncated = true
			// Removes segments the run would compact next.
			require.NoError(t, l.Truncate(6))
		}
	}
	cl, err := New(opts)
	require.NoError(t, err)
	l = cl.(*commitLog)
	defer l.Close()
	appendToLog(t, l, cleanTestEntries, false)
	l.SetHighWatermark(5)

	require.NoError(t, l.Clean())
	require.True(t, truncated)
	requireConsistent(t, l, 5)
	require.Equal(t, want, readAll(t, l))
}

// Ensure closing the log while compacting (e.g. pausing the partition)
// doesn't install anything: every message is there after reopening.
func TestCloseDuringCompactionKeepsData(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	var l *commitLog
	opts := cleanTestOptions(path)
	opts.compactHook = func() { l.Close() }
	cl, err := New(opts)
	require.NoError(t, err)
	l = cl.(*commitLog)
	appendToLog(t, l, cleanTestEntries, true)
	before := readAll(t, l)

	require.Equal(t, ErrCommitLogClosed, errors.Cause(l.Clean()))

	reopened, err := New(cleanTestOptions(path))
	require.NoError(t, err)
	defer reopened.Close()
	require.Equal(t, before, readAll(t, reopened))
}

// Ensure cleaning a closed log, or compacting closed segments, fails without
// touching the data (a closed segment's scan used to end silently, and the
// empty or partial copy replaced the segment).
func TestCleanClosedLogKeepsData(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	l, err := New(cleanTestOptions(path))
	require.NoError(t, err)
	appendToLog(t, l.(*commitLog), cleanTestEntries, true)
	before := readAll(t, l)
	segments := l.(*commitLog).Segments()
	require.NoError(t, l.Close())

	require.Equal(t, ErrCommitLogClosed, l.Clean())
	cleaner := newCompactCleaner(compactCleanerOptions{Logger: noopLogger()})
	_, err = cleaner.Compact(9, segments)
	require.Error(t, err)
	matches, err := filepath.Glob(filepath.Join(path, "*"+cleanedSuffix))
	require.NoError(t, err)
	require.Empty(t, matches, "temporary copies left")

	reopened, err := New(cleanTestOptions(path))
	require.NoError(t, err)
	defer reopened.Close()
	require.Equal(t, before, readAll(t, reopened))
}

// Ensure a closed log doesn't get a new segment.
func TestSplitClosedLog(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	cl, err := New(cleanTestOptions(path))
	require.NoError(t, err)
	l := cl.(*commitLog)
	appendToLog(t, l, cleanTestEntries[:2], true)
	active := l.activeSegment()
	require.NoError(t, l.Close())
	files, err := os.ReadDir(path)
	require.NoError(t, err)

	require.Equal(t, ErrCommitLogClosed, l.split(active))
	after, err := os.ReadDir(path)
	require.NoError(t, err)
	require.Len(t, after, len(files))
}

// Ensure a reader positioned in a segment that retention deletes moves on to
// the oldest remaining message instead of failing.
func TestReaderSurvivesRetention(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	cl, err := New(Options{Path: path, MaxSegmentBytes: 100, MaxLogMessages: 4, CleanerInterval: time.Hour})
	require.NoError(t, err)
	l := cl.(*commitLog)
	defer l.Close()
	appendToLog(t, l, cleanTestEntries, true)

	r, err := l.NewReader(0, true)
	require.NoError(t, err)
	require.NoError(t, l.Clean())
	oldest := l.Segments()[0].BaseOffset // Test messages have no timestamps: FirstOffset isn't tracked
	require.Greater(t, oldest, int64(0))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, offset, _, _, err := r.ReadMessage(ctx, make([]byte, 28))
	require.NoError(t, err)
	require.Equal(t, oldest, offset)
}

// Ensure a segment closed after the key scan isn't replaced by a partial (or
// empty) copy when compaction rewrites it: its scan error isn't taken for the
// end of the segment.
func TestCompactClosedSegmentKeepsData(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	var l *commitLog
	closed := false
	opts := cleanTestOptions(path)
	opts.compactHook = func() {
		if !closed {
			closed = true
			require.NoError(t, l.Segments()[1].Close())
		}
	}
	cl, err := New(opts)
	require.NoError(t, err)
	l = cl.(*commitLog)
	appendToLog(t, l, cleanTestEntries, true)
	before := readAll(t, l)
	second := l.Segments()[1]

	require.Error(t, l.Clean())
	require.NoError(t, l.Close())
	reopened, err := New(cleanTestOptions(path))
	require.NoError(t, err)
	defer reopened.Close()
	after := readAll(t, reopened)
	for offset := second.BaseOffset; offset < second.NextOffset(); offset++ {
		require.Equal(t, before[offset], after[offset], "offset %d", offset)
	}
}

// Ensure a segment a truncation above the HW makes the last one, just before
// its compacted copy is installed, is skipped (the copy is discarded).
func TestCleanTruncateSegmentBeingInstalled(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	var l *commitLog
	calls := 0
	opts := cleanTestOptions(path)
	opts.compactHook = func() {
		calls++
		if calls == 2 { // Installing the segment at offset 2
			require.NoError(t, l.Truncate(4))
		}
	}
	cl, err := New(opts)
	require.NoError(t, err)
	l = cl.(*commitLog)
	defer l.Close()
	appendToLog(t, l, cleanTestEntries, false)
	l.SetHighWatermark(3)
	before := readAll(t, l)

	require.NoError(t, l.Clean())
	require.Equal(t, 2, calls)
	requireConsistent(t, l, 3)
	after := readAll(t, l)
	require.NotContains(t, after, int64(0), "first segment not compacted")
	require.Equal(t, before[2], after[2], "last segment compacted")
	matches, err := filepath.Glob(filepath.Join(path, "*"+cleanedSuffix))
	require.NoError(t, err)
	require.Empty(t, matches, "compacted copy left")
}

// Ensure a segment a truncation makes active again, and that takes appends and
// rolls before its compacted copy is installed, keeps those appends: the copy
// predates them and is discarded.
func TestCleanSkipsSegmentChangedSinceScan(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	var (
		l        *commitLog
		armed    bool
		appended []int64
	)
	opts := cleanTestOptions(path)
	opts.MaxSegmentBytes = 150 // Four messages
	opts.compactHook = func() {
		if !armed {
			return
		}
		armed = false
		require.NoError(t, l.Truncate(l.Segments()[1].BaseOffset)) // The first segment is active again
		for len(l.Segments()) < 2 {                                // Append until it rolls
			offsets, err := l.Append([]*Message{{Key: []byte("n"), Value: []byte("v")}})
			require.NoError(t, err)
			appended = append(appended, offsets...)
		}
	}
	cl, err := New(opts)
	require.NoError(t, err)
	l = cl.(*commitLog)
	defer l.Close()
	appendToLog(t, l, []keyValue{
		{[]byte("x"), []byte("1")}, {[]byte("y"), []byte("1")}, {[]byte("x"), []byte("2")}, {[]byte("y"), []byte("2")},
		{[]byte("z"), []byte("1")}, {[]byte("w"), []byte("1")}, {[]byte("u"), []byte("1")}, {[]byte("v"), []byte("1")},
	}, false)
	require.Equal(t, int64(4), l.Segments()[1].BaseOffset)
	l.SetHighWatermark(2)
	require.NoError(t, l.Clean()) // Drops x=1: the first segment has room again

	l.SetHighWatermark(3) // Supersedes y=1; the second segment is uncommitted
	armed = true
	require.NoError(t, l.Clean())
	require.NotEmpty(t, appended)
	msgs := readAll(t, l)
	for _, offset := range appended {
		require.Equal(t, "n=v", msgs[offset], "appended offset %d lost", offset)
	}
}

// Ensure compaction leaves a segment it has nothing to remove from as it is
// (no rewrite).
func TestCompactSkipsUnchangedSegments(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	cl, err := New(cleanTestOptions(path))
	require.NoError(t, err)
	l := cl.(*commitLog)
	defer l.Close()
	entries := make([]keyValue, 0, 10)
	for i := 0; i < 10; i++ {
		entries = append(entries, keyValue{[]byte{byte('a' + i)}, []byte("v")}) // Unique keys
	}
	appendToLog(t, l, entries, true)
	before := l.Segments()
	require.NoError(t, l.Clean())
	after := l.Segments()
	require.Equal(t, len(before), len(after))
	for i := range before {
		require.Same(t, before[i], after[i])
	}
	matches, err := filepath.Glob(filepath.Join(path, "*"+cleanedSuffix))
	require.NoError(t, err)
	require.Empty(t, matches)
}

// Ensure an age-based roll from the cleaner doesn't happen while an append is
// writing to the active segment: the new segment would take its base offset
// from the old one's end while the append adds those offsets to the old one
// (duplicate offsets across segments).
func TestRollWaitsForAppend(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	const age = 200 * time.Millisecond
	var l *commitLog
	rolled := make(chan error, 1)
	armed := false
	opts := Options{Path: path, MaxSegmentBytes: 1 << 20, MaxSegmentAge: age, CleanerInterval: time.Hour}
	opts.appendHook = func() {
		if !armed {
			return
		}
		armed = false
		time.Sleep(age + 50*time.Millisecond)                  // The active segment is now due to roll
		go func() { _, err := l.rollIfDue(); rolled <- err }() // As cleanerLoop does
		time.Sleep(100 * time.Millisecond)                     // Let it roll if it can
	}
	cl, err := New(opts)
	require.NoError(t, err)
	l = cl.(*commitLog)
	defer l.Close()
	msg := func() []*Message {
		return []*Message{{Key: []byte("k"), Value: []byte("v"), Timestamp: time.Now().UnixNano()}}
	}
	_, err = l.Append(msg()) // The segment's first write: it's due after age
	require.NoError(t, err)
	armed = true
	_, err = l.Append(msg())
	require.NoError(t, err)
	require.NoError(t, <-rolled)

	segments := l.Segments()
	require.Len(t, segments, 2, "rolled")
	require.Equal(t, segments[0].NextOffset(), segments[1].BaseOffset,
		"the new segment starts at %d, the old one ends at %d", segments[1].BaseOffset,
		segments[0].NextOffset()-1)
}
