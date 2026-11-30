package commitlog

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// opLog records the durability-relevant file operations (see fsOpHook) and
// the size of each file when it was last synced.
type opLog struct {
	mu     sync.Mutex
	ops    []string // "op base-name"
	synced map[string]int64
}

func recordOps(t *testing.T) *opLog {
	o := &opLog{synced: make(map[string]int64)}
	fsOpHook.Store(func(op, path string) {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.ops = append(o.ops, op+" "+filepath.Base(path))
		if op == "sync" {
			if fi, err := os.Stat(path); err == nil {
				o.synced[path] = fi.Size()
			}
		}
	})
	t.Cleanup(func() { fsOpHook.Store(func(op, path string) {}) })
	return o
}

// index returns the position of the first op matching prefix and containing
// name, or -1.
func (o *opLog) index(prefix, name string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i, op := range o.ops {
		if strings.HasPrefix(op, prefix+" ") && strings.Contains(op, name) {
			return i
		}
	}
	return -1
}

// after returns the position of the first op matching prefix (and name) after
// position i, or -1.
func (o *opLog) after(i int, prefix, name string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	for j := i + 1; j < len(o.ops); j++ {
		if strings.HasPrefix(o.ops[j], prefix+" ") && strings.Contains(o.ops[j], name) {
			return j
		}
	}
	return -1
}

// powerLoss copies the log directory as a power loss would leave it: every
// file cut back to its size at its last sync (zero-filled up to its current
// size if zeroFill: the size persisted but not the data), files never synced
// emptied. Namespace changes aren't reverted (see the dirsync ordering tests).
func (o *opLog) powerLoss(t *testing.T, dir string, zeroFill bool) string {
	o.mu.Lock()
	defer o.mu.Unlock()
	dst := tempDir(t)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		src := filepath.Join(dir, e.Name())
		data, err := os.ReadFile(src)
		require.NoError(t, err)
		if !strings.HasSuffix(e.Name(), logSuffix) && !strings.HasSuffix(e.Name(), indexSuffix) {
			// Checkpoints are written atomically (synced temp file + rename).
			require.NoError(t, os.WriteFile(filepath.Join(dst, e.Name()), data, 0o644))
			continue
		}
		keep := o.synced[src] // 0 if never synced
		if keep > int64(len(data)) {
			keep = int64(len(data))
		}
		out := append([]byte(nil), data[:keep]...)
		if zeroFill {
			out = append(out, make([]byte, int64(len(data))-keep)...)
		}
		require.NoError(t, os.WriteFile(filepath.Join(dst, e.Name()), out, 0o644))
	}
	return dst
}

func durabilityOptions(path string) Options {
	return Options{Path: path, MaxSegmentBytes: 200, CleanerInterval: time.Hour, HWCheckpointInterval: time.Hour}
}

func appendN(t *testing.T, l CommitLog, n int) {
	for i := 0; i < n; i++ {
		_, err := l.Append([]*Message{{Key: []byte("k"), Value: []byte("value"), Timestamp: time.Now().UnixNano()}})
		require.NoError(t, err)
	}
}

// Ensure a roll makes the old segment durable (log, then index) before the
// new segment's file exists, and the new file durable after.
func TestRollSyncsBeforeNextSegment(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	ops := recordOps(t)
	l, err := New(durabilityOptions(path))
	require.NoError(t, err)
	defer l.Close()
	appendN(t, l, 10) // Several rolls (200-byte segments)
	segments := l.(*commitLog).Segments()
	require.Greater(t, len(segments), 1)

	next := filepath.Base(segments[1].logPath())
	create := ops.index("create", next)
	require.GreaterOrEqual(t, create, 0)
	first := filepath.Base(segments[0].logPath())
	logSync := ops.index("sync", first)
	require.GreaterOrEqual(t, logSync, 0, "old segment's log not synced")
	require.Less(t, logSync, create, "old segment's log synced after the next segment exists")
	indexSync := ops.after(logSync, "sync", strings.TrimSuffix(first, logSuffix)+indexSuffix)
	require.GreaterOrEqual(t, indexSync, 0)
	require.Less(t, indexSync, create, "old segment's index synced after the next segment exists")
	require.Greater(t, ops.after(create, "dirsync", ""), create, "new segment's file not made durable")
}

// Ensure closing a segment syncs its log before its index (a cleanly closed
// index vouches for the log).
func TestCloseSyncsLogBeforeIndex(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	ops := recordOps(t)
	l, err := New(Options{Path: path, MaxSegmentBytes: 1 << 20, CleanerInterval: time.Hour, HWCheckpointInterval: time.Hour})
	require.NoError(t, err)
	appendN(t, l, 3)
	require.NoError(t, l.Close())
	name := filepath.Base(l.(*commitLog).Segments()[0].logPath())
	logSync := ops.index("sync", name)
	require.GreaterOrEqual(t, logSync, 0, "log not synced on close")
	indexSync := ops.after(logSync, "sync", strings.TrimSuffix(name, logSuffix)+indexSuffix)
	require.Greater(t, indexSync, logSync)
}

// Ensure a truncation's file changes are durable before the leader epoch
// checkpoint records it.
func TestTruncateDurableBeforeEpochCheckpoint(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	ops := recordOps(t)
	l, err := New(durabilityOptions(path))
	require.NoError(t, err)
	defer l.Close()
	require.NoError(t, l.NewLeaderEpoch(1))
	appendN(t, l, 5)
	require.NoError(t, l.NewLeaderEpoch(2))
	appendN(t, l, 5)
	// Cut at a segment boundary within epoch 2's range: later segments are
	// only removed (no copy replaces one), and epoch 2 is cleared (the
	// checkpoint is rewritten).
	var cut int64 = -1
	for _, seg := range l.(*commitLog).Segments() {
		if seg.BaseOffset > 5 {
			cut = seg.BaseOffset
			break
		}
	}
	require.Greater(t, cut, int64(5))
	require.NoError(t, l.NewLeaderEpoch(3))
	appendN(t, l, 1)
	ops.mu.Lock()
	start := len(ops.ops)
	ops.mu.Unlock()
	require.NoError(t, l.Truncate(cut))
	dirsync := ops.after(start-1, "dirsync", "")
	checkpoint := ops.after(start-1, "checkpoint", leaderEpochFileName)
	require.GreaterOrEqual(t, dirsync, 0, "truncation not made durable")
	require.GreaterOrEqual(t, checkpoint, 0)
	require.Less(t, dirsync, checkpoint)
}

// Ensure a compacted segment's copy is durable before it replaces the
// original, and the renames durable after.
func TestReplaceSyncsBeforeRename(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	ops := recordOps(t)
	opts := cleanTestOptions(path)
	opts.HWCheckpointInterval = time.Hour
	l, err := New(opts)
	require.NoError(t, err)
	defer l.Close()
	appendToLog(t, l.(*commitLog), cleanTestEntries, true)
	require.NoError(t, l.Clean())
	rename := ops.index("rename", cleanedSuffix)
	require.GreaterOrEqual(t, rename, 0, "nothing compacted")
	copyName := strings.TrimPrefix(ops.ops[rename], "rename ")
	sync := ops.index("sync", copyName)
	require.GreaterOrEqual(t, sync, 0, "copy not synced")
	require.Less(t, sync, rename)
	require.Greater(t, ops.after(rename, "dirsync", ""), rename, "renames not made durable")
}

// Ensure a log survives a power loss after rolling (no clean close): every
// segment but the last is complete on disk, and the log opens with the
// messages synced so far.
func TestPowerLossAfterRolls(t *testing.T) {
	for _, zeroFill := range []bool{false, true} {
		path := tempDir(t)
		defer remove(t, path)
		ops := recordOps(t)
		l, err := New(durabilityOptions(path))
		require.NoError(t, err)
		appendN(t, l, 10)
		segments := l.(*commitLog).Segments()
		require.Greater(t, len(segments), 2)
		syncedEnd := segments[len(segments)-2].NextOffset() - 1 // Rolls synced everything before the last segment

		crashed := ops.powerLoss(t, path, zeroFill)
		defer remove(t, crashed)
		l.Close()
		reopened, err := New(durabilityOptions(crashed))
		require.NoError(t, err, "zeroFill=%v", zeroFill)
		require.GreaterOrEqual(t, reopened.NewestOffset(), syncedEnd, "zeroFill=%v", zeroFill)
		requireReadable(t, reopened)
		reopened.Close()
	}
}

// Ensure a log closed cleanly survives a power loss right after: closing made
// every message durable before the index that vouches for it.
func TestPowerLossAfterClose(t *testing.T) {
	for _, zeroFill := range []bool{false, true} {
		path := tempDir(t)
		defer remove(t, path)
		ops := recordOps(t)
		l, err := New(Options{Path: path, MaxSegmentBytes: 1 << 20, CleanerInterval: time.Hour, HWCheckpointInterval: time.Hour})
		require.NoError(t, err)
		appendN(t, l, 5)
		newest := l.NewestOffset()
		require.NoError(t, l.Close())

		crashed := ops.powerLoss(t, path, zeroFill)
		defer remove(t, crashed)
		reopened, err := New(Options{Path: crashed, MaxSegmentBytes: 1 << 20, CleanerInterval: time.Hour})
		require.NoError(t, err, "zeroFill=%v", zeroFill)
		require.Equal(t, newest, reopened.NewestOffset(), "zeroFill=%v", zeroFill)
		requireReadable(t, reopened)
		reopened.Close()
	}
}

// requireReadable reads the whole log.
func requireReadable(t *testing.T, l CommitLog) {
	if l.NewestOffset() < 0 {
		return
	}
	readAll(t, l)
}

// Ensure a flush syncs the active log only if it was written since the last
// one, and checkpoints the HW only if it changed.
func TestFlushOnlyWhenChanged(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	ops := recordOps(t)
	cl, err := New(Options{Path: path, MaxSegmentBytes: 1 << 20, CleanerInterval: time.Hour, HWCheckpointInterval: time.Hour})
	require.NoError(t, err)
	l := cl.(*commitLog)
	defer l.Close()
	appendN(t, l, 3)
	l.SetHighWatermark(2)

	count := func() int {
		ops.mu.Lock()
		defer ops.mu.Unlock()
		return len(ops.ops)
	}
	before := count()
	require.NoError(t, l.flush())
	require.Greater(t, ops.after(before-1, "sync", logSuffix), before-1, "written log not synced")
	require.Greater(t, ops.after(before-1, "checkpoint", hwFileName), before-1, "changed HW not checkpointed")

	idle := count()
	require.NoError(t, l.flush())
	require.Equal(t, idle, count(), "flushed an unchanged log")
}

// Ensure lowering the HW checkpoint is made durable right away (an older,
// higher one coming back after a power loss could count uncommitted messages
// as committed).
func TestLowerHWCheckpointIsDurable(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	ops := recordOps(t)
	cl, err := New(Options{Path: path, MaxSegmentBytes: 1 << 20, CleanerInterval: time.Hour, HWCheckpointInterval: time.Hour})
	require.NoError(t, err)
	l := cl.(*commitLog)
	defer l.Close()
	appendN(t, l, 3)
	l.SetHighWatermark(2)
	require.NoError(t, l.CheckpointHW())

	ops.mu.Lock()
	start := len(ops.ops)
	ops.mu.Unlock()
	l.OverrideHighWatermark(1)
	require.NoError(t, l.CheckpointHW())
	checkpoint := ops.after(start-1, "checkpoint", hwFileName)
	require.GreaterOrEqual(t, checkpoint, 0)
	require.Greater(t, ops.after(checkpoint, "dirsync", ""), checkpoint, "lowered HW not made durable")
}

// Ensure an append (or a cleaner roll) on a closed log whose active segment is
// due to roll returns instead of retrying forever.
func TestRollOnClosedLogReturns(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	cl, err := New(durabilityOptions(path))
	require.NoError(t, err)
	l := cl.(*commitLog)
	for !l.activeSegment().CheckSplit(0) {
		appendN(t, l, 1)
	}
	require.NoError(t, l.Close())

	done := make(chan error, 2)
	go func() {
		_, err := l.Append([]*Message{{Value: []byte("x")}})
		done <- err
	}()
	go func() {
		_, err := l.rollIfDue()
		done <- err
	}()
	for i := 0; i < 2; i++ {
		select {
		case err := <-done:
			require.Error(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("a roll on a closed log never returned")
		}
	}
}

// Ensure appends don't wait for a flush's fsync.
func TestFlushDoesNotBlockAppends(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	cl, err := New(Options{Path: path, MaxSegmentBytes: 1 << 20, CleanerInterval: time.Hour, HWCheckpointInterval: time.Hour})
	require.NoError(t, err)
	l := cl.(*commitLog)
	defer l.Close()
	appendN(t, l, 1)

	syncing := make(chan struct{})
	release := make(chan struct{})
	fsOpHook.Store(func(op, path string) {
		if op == "sync" && strings.HasSuffix(path, logSuffix) {
			close(syncing)
			<-release
		}
	})
	defer fsOpHook.Store(func(op, path string) {})
	flushed := make(chan error, 1)
	go func() { flushed <- l.flush() }()
	<-syncing

	appended := make(chan error, 1)
	go func() {
		_, err := l.Append([]*Message{{Value: []byte("x")}})
		appended <- err
	}()
	select {
	case err := <-appended:
		require.NoError(t, err)
	case <-time.After(time.Second):
		close(release)
		t.Fatal("append waited for the flush's fsync")
	}
	close(release)
	require.NoError(t, <-flushed)
}
