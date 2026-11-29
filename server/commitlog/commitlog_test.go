package commitlog

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var (
	headers = map[string][]byte{
		"foo": []byte("bar"),
	}
	msgs = []*Message{
		{Value: []byte("one"), Timestamp: 1, LeaderEpoch: 42, Headers: headers},
		{Value: []byte("two"), Timestamp: 2, LeaderEpoch: 42, Headers: headers},
		{Value: []byte("three"), Timestamp: 3, LeaderEpoch: 42, Headers: headers},
		{Value: []byte("four"), Timestamp: 4, LeaderEpoch: 42, Headers: headers},
		{Value: nil, Timestamp: 5, LeaderEpoch: 42, Headers: headers},
	}
)

func TestNewCommitLog(t *testing.T) {
	var err error
	l, cleanup := setup(t)
	defer l.Close()
	defer cleanup()

	_, err = l.Append(msgs)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r, err := l.NewReader(0, true)
	require.NoError(t, err)

	headers := make([]byte, 28)
	for i, exp := range msgs {
		msg, offset, timestamp, leaderEpoch, err := r.ReadMessage(ctx, headers)
		require.NoError(t, err)
		require.Equal(t, int64(i), offset)
		require.Equal(t, msgs[i].Timestamp, timestamp)
		require.Equal(t, msgs[i].LeaderEpoch, leaderEpoch)
		require.Equal(t, []byte("bar"), msg.Headers()["foo"])
		compareMessages(t, exp, msg)
	}
}

func TestNewCommitLogEmptyPath(t *testing.T) {
	_, err := New(Options{})
	require.Error(t, err)
}

func TestAppendMessageSet(t *testing.T) {
	var err error
	l, cleanup := setup(t)
	defer l.Close()
	defer cleanup()

	set, _, err := newMessageSetFromProto(0, 0, msgs, false)
	require.NoError(t, err)

	offsets, err := l.AppendMessageSet(set)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 1, 2, 3, 4}, offsets)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r, err := l.NewReader(0, true)
	require.NoError(t, err)

	headers := make([]byte, 28)
	for i, exp := range msgs {
		msg, offset, timestamp, leaderEpoch, err := r.ReadMessage(ctx, headers)
		require.NoError(t, err)
		require.Equal(t, int64(i), offset)
		require.Equal(t, msgs[i].Timestamp, timestamp)
		require.Equal(t, msgs[i].LeaderEpoch, leaderEpoch)
		compareMessages(t, exp, msg)
	}
}

func TestCommitLogRecover(t *testing.T) {
	for _, test := range segmentSizeTests {
		t.Run(test.name, func(t *testing.T) {
			var err error
			opts := Options{
				Path:            tempDir(t),
				MaxSegmentBytes: test.segmentSize,
			}
			l, cleanup := setupWithOptions(t, opts)
			defer cleanup()

			// Append some messages.
			numMsgs := 10
			msgs := make([]*Message, numMsgs)
			for i := 0; i < numMsgs; i++ {
				msgs[i] = &Message{Value: []byte(strconv.Itoa(i))}
			}
			for _, msg := range msgs {
				_, err := l.Append([]*Message{msg})
				require.NoError(t, err)
			}

			// Read them back as a sanity check.
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r, err := l.NewReader(0, true)
			require.NoError(t, err)

			headers := make([]byte, 28)
			for i, exp := range msgs {
				msg, offset, timestamp, leaderEpoch, err := r.ReadMessage(ctx, headers)
				require.NoError(t, err)
				compareMessages(t, exp, msg)
				require.Equal(t, int64(i), offset)
				require.Equal(t, msgs[i].Timestamp, timestamp)
				require.Equal(t, msgs[i].LeaderEpoch, leaderEpoch)
			}

			// Close the log and reopen, then ensure we read back the same
			// messages.
			require.NoError(t, l.Close())
			l, cleanup = setupWithOptions(t, opts)
			defer cleanup()
			defer l.Close()

			ctx, cancel = context.WithCancel(context.Background())
			defer cancel()
			r, err = l.NewReader(0, true)
			require.NoError(t, err)
			for i, exp := range msgs {
				msg, offset, timestamp, leaderEpoch, err := r.ReadMessage(ctx, headers)
				require.NoError(t, err)
				compareMessages(t, exp, msg)
				require.Equal(t, int64(i), offset)
				require.Equal(t, msgs[i].Timestamp, timestamp)
				require.Equal(t, msgs[i].LeaderEpoch, leaderEpoch)
			}
		})
	}
}

func TestCommitLogRecoverHW(t *testing.T) {
	opts := Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 100,
		MaxLogBytes:     100,
	}
	l, cleanup := setupWithOptions(t, opts)
	defer cleanup()
	l.SetHighWatermark(100)
	require.Equal(t, int64(100), l.HighWatermark())
	require.NoError(t, l.Close())
	l, cleanup = setupWithOptions(t, opts)
	defer cleanup()
	defer l.Close()
	require.Equal(t, int64(100), l.HighWatermark())
}

func TestOverrideHighWatermark(t *testing.T) {
	l, cleanup := setup(t)
	defer l.Close()
	defer cleanup()

	l.SetHighWatermark(100)
	require.Equal(t, int64(100), l.HighWatermark())
	l.OverrideHighWatermark(90)
	require.Equal(t, int64(90), l.HighWatermark())
}

func BenchmarkCommitLog(b *testing.B) {
	var err error
	l, cleanup := setup(b)
	defer l.Close()
	defer cleanup()

	for i := 0; i < b.N; i++ {
		_, err = l.Append(msgs)
		require.NoError(b, err)
	}
}

func TestOffsets(t *testing.T) {
	l, cleanup := setupWithOptions(t, Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 20,
	})
	defer l.Close()
	defer cleanup()
	require.Equal(t, int64(-1), l.OldestOffset())
	require.Equal(t, int64(-1), l.NewestOffset())

	numMsgs := 5
	msgs := make([]*Message, numMsgs)
	for i := 0; i < numMsgs; i++ {
		msgs[i] = &Message{Value: []byte(strconv.Itoa(i))}
	}
	_, err := l.Append(msgs)
	require.NoError(t, err)

	require.Equal(t, int64(0), l.OldestOffset())
	require.Equal(t, int64(4), l.NewestOffset())
}

func TestDelete(t *testing.T) {
	l, cleanup := setup(t)
	defer cleanup()
	_, err := os.Stat(l.Path)
	require.False(t, os.IsNotExist(err))
	require.NoError(t, l.Delete())
	_, err = os.Stat(l.Path)
	require.True(t, os.IsNotExist(err))
}

func TestCleaner(t *testing.T) {
	l, cleanup := setup(t)
	defer l.Close()
	defer cleanup()

	_, err := l.Append(msgs)
	require.NoError(t, err)
	segments := l.Segments()
	require.Equal(t, 1, len(l.Segments()))

	_, err = l.Append(msgs)
	require.NoError(t, err)

	require.NoError(t, l.Clean())

	require.Equal(t, 1, len(l.Segments()))
	for i, s := range l.Segments() {
		require.NotEqual(t, s, segments[i])
	}
}

// Ensure Clean deletes leader epoch offsets from the cache when segments are
// deleted but compaction is not run.
func TestCleanerDeleteLeaderEpochOffsets(t *testing.T) {
	l, cleanup := setupWithOptions(t, Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 6,
		MaxLogMessages:  5,
	})
	defer l.Close()
	defer cleanup()

	require.Equal(t, uint64(0), l.LastLeaderEpoch())
	requireEpochEnd(t, l, 0, 0, -1)

	// Add some messages.
	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{
			Value:       []byte(strconv.Itoa(i)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 1,
		}})
		require.NoError(t, err)
	}

	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{
			Value:       []byte(strconv.Itoa(i + 5)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 2,
		}})
		require.NoError(t, err)
	}

	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{
			Value:       []byte(strconv.Itoa(i + 10)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 3,
		}})
		require.NoError(t, err)
	}

	require.Equal(t, 15, len(l.Segments()))

	require.Equal(t, 3, len(l.leaderEpochCache.epochOffsets))
	require.Equal(t, uint64(3), l.LastLeaderEpoch())
	requireEpochEnd(t, l, 0, 0, -1)
	requireEpochEnd(t, l, 1, 1, 4)
	requireEpochEnd(t, l, 2, 2, 9)
	requireEpochEnd(t, l, 3, 3, 14)

	// Force a clean.
	require.NoError(t, l.Clean())

	require.Equal(t, 5, len(l.Segments()))
	require.Equal(t, int64(10), l.OldestOffset())
	require.Equal(t, int64(14), l.NewestOffset())
	require.Equal(t, 1, len(l.leaderEpochCache.epochOffsets))
	require.Equal(t, uint64(3), l.LastLeaderEpoch())
	// Epochs 1 and 2 are gone: no epoch at or below them (epoch 0), ending
	// before the first remaining epoch.
	requireEpochEnd(t, l, 0, 0, 9)
	requireEpochEnd(t, l, 1, 0, 9)
	requireEpochEnd(t, l, 2, 0, 9)
	requireEpochEnd(t, l, 3, 3, 14)
}

func requireEpochEnd(t *testing.T, l *commitLog, epoch, wantEpoch uint64, wantEnd int64) {
	t.Helper()
	gotEpoch, gotEnd := l.LastOffsetForLeaderEpoch(epoch)
	require.Equal(t, wantEpoch, gotEpoch, "epoch for %d", epoch)
	require.Equal(t, wantEnd, gotEnd, "end offset for %d", epoch)
}

// Ensure compaction doesn't move leader epoch start offsets to the first
// message of each epoch that survives it: followers truncate against them.
func TestCleanerKeepsLeaderEpochOffsetsOnCompaction(t *testing.T) {
	l, cleanup := setupWithOptions(t, Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 6,
		Compact:         true,
	})
	defer l.Close()
	defer cleanup()

	require.Equal(t, uint64(0), l.LastLeaderEpoch())
	requireEpochEnd(t, l, 0, 0, -1)

	// Add some messages.
	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{
			Key:         []byte("foo"),
			Value:       []byte(strconv.Itoa(i)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 1,
		}})
		require.NoError(t, err)
	}

	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{
			Key:         []byte("bar"),
			Value:       []byte(strconv.Itoa(i + 5)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 2,
		}})
		require.NoError(t, err)
	}

	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{
			Key:         []byte("baz"),
			Value:       []byte(strconv.Itoa(i + 10)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 3,
		}})
		require.NoError(t, err)
	}

	// Set the HW so compaction will run.
	l.SetHighWatermark(l.NewestOffset())

	require.Equal(t, 15, len(l.Segments()))

	require.Equal(t, 3, len(l.leaderEpochCache.epochOffsets))
	require.Equal(t, uint64(3), l.LastLeaderEpoch())
	requireEpochEnd(t, l, 1, 1, 4)
	requireEpochEnd(t, l, 2, 2, 9)
	requireEpochEnd(t, l, 3, 3, 14)

	// Force a clean.
	require.NoError(t, l.Clean())

	require.Equal(t, 3, len(l.Segments()))
	require.Equal(t, int64(4), l.OldestOffset())
	require.Equal(t, int64(14), l.NewestOffset())
	// Epoch 1's messages before the oldest remaining offset are gone, so its
	// start moves to it; epochs 2 and 3 keep their starts (5 and 10) even
	// though compaction removed their first messages.
	require.Equal(t, 3, len(l.leaderEpochCache.epochOffsets))
	require.Equal(t, uint64(3), l.LastLeaderEpoch())
	requireEpochEnd(t, l, 0, 0, 3)
	requireEpochEnd(t, l, 1, 1, 4)
	requireEpochEnd(t, l, 2, 2, 9)
	requireEpochEnd(t, l, 3, 3, 14)
}

// Ensure EarliestOffsetAfterTimestamp returns the earliest offset whose
// timestamp is greater than or equal to the given timestamp.
func TestEarliestOffsetAfterTimestamp(t *testing.T) {
	opts := Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 100,
	}
	l, cleanup := setupWithOptions(t, opts)
	defer cleanup()

	// Append some messages.
	numMsgs := 10
	msgs := make([]*Message, numMsgs)
	for i := 0; i < numMsgs; i++ {
		msgs[i] = &Message{Value: []byte(strconv.Itoa(i)), Timestamp: int64(i * 10)}
	}
	for _, msg := range msgs {
		_, err := l.Append([]*Message{msg})
		require.NoError(t, err)
	}

	// Underflowed timestamp should return the first offset.
	offset, err := l.EarliestOffsetAfterTimestamp(-1)
	require.NoError(t, err)
	require.Equal(t, int64(0), offset)

	// Find offset in the first segment.
	offset, err = l.EarliestOffsetAfterTimestamp(20)
	require.NoError(t, err)
	require.Equal(t, int64(2), offset)

	// Find offset in an inner segment.
	offset, err = l.EarliestOffsetAfterTimestamp(30)
	require.NoError(t, err)
	require.Equal(t, int64(3), offset)

	// Find offset in the last segment.
	offset, err = l.EarliestOffsetAfterTimestamp(90)
	require.NoError(t, err)
	require.Equal(t, int64(9), offset)

	// Overflowed timestamp should return the next offset.
	offset, err = l.EarliestOffsetAfterTimestamp(500)
	require.NoError(t, err)
	require.Equal(t, int64(10), offset)

	// Find offset for timestamp not present in log. Should return offset with
	// next highest timestamp.
	offset, err = l.EarliestOffsetAfterTimestamp(25)
	require.NoError(t, err)
	require.Equal(t, int64(3), offset)
}

// Ensure EarliestOffsetAfterTimestamp returns the next assignable offset
// when the log is empty.
func TestEarliestOffsetAfterTimestampEmptyLog(t *testing.T) {
	opts := Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 100,
	}
	l, cleanup := setupWithOptions(t, opts)
	defer cleanup()

	offset, err := l.EarliestOffsetAfterTimestamp(100)
	require.NoError(t, err)
	require.Equal(t, int64(0), offset)
}

// Ensure LatestOffsetBeforeTimestamp returns the latest offset whose
// timestamp is less than or equal to the given timestamp.
func TestLatestOffsetBeforeTimestamp(t *testing.T) {
	opts := Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 100,
	}
	l, cleanup := setupWithOptions(t, opts)
	defer cleanup()

	// Append some messages.
	numMsgs := 10
	msgs := make([]*Message, numMsgs)
	for i := 0; i < numMsgs; i++ {
		msgs[i] = &Message{Value: []byte(strconv.Itoa(i)), Timestamp: int64(i * 10)}
	}
	for _, msg := range msgs {
		_, err := l.Append([]*Message{msg})
		require.NoError(t, err)
	}

	// Underflowed timestamp should return an error.
	_, err := l.LatestOffsetBeforeTimestamp(-1)
	require.Error(t, err)

	// Find offset for timestamp right after first entry.
	offset, err := l.LatestOffsetBeforeTimestamp(5)
	require.NoError(t, err)
	require.Equal(t, int64(0), offset)

	// Find offset in the first segment.
	offset, err = l.LatestOffsetBeforeTimestamp(20)
	require.NoError(t, err)
	require.Equal(t, int64(2), offset)

	// Find offset in an inner segment.
	offset, err = l.LatestOffsetBeforeTimestamp(30)
	require.NoError(t, err)
	require.Equal(t, int64(3), offset)

	// Find offset in the last segment.
	offset, err = l.LatestOffsetBeforeTimestamp(90)
	require.NoError(t, err)
	require.Equal(t, int64(9), offset)

	// Overflowed timestamp should return high water mark.
	offset, err = l.LatestOffsetBeforeTimestamp(500)
	require.NoError(t, err)
	require.Equal(t, int64(9), offset)

	// Find offset for timestamp not present in log. Should return offset with
	// next lowest timestamp.
	offset, err = l.LatestOffsetBeforeTimestamp(25)
	require.NoError(t, err)
	require.Equal(t, int64(2), offset)
}

// Ensure Truncate removes log entries up to the given offset and that the
// leader epoch cache is also truncated.
func TestTruncate(t *testing.T) {
	l, cleanup := setupWithOptions(t, Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 6,
	})
	defer l.Close()
	defer cleanup()

	// Add some messages.
	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{
			Value:       []byte(strconv.Itoa(i)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 1,
		}})
		require.NoError(t, err)
	}

	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{
			Value:       []byte(strconv.Itoa(i + 5)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 2,
		}})
		require.NoError(t, err)
	}

	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{
			Value:       []byte(strconv.Itoa(i + 10)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 3,
		}})
		require.NoError(t, err)
	}

	require.Equal(t, int64(14), l.NewestOffset())
	require.Equal(t, 3, len(l.leaderEpochCache.epochOffsets))
	require.Equal(t, uint64(3), l.LastLeaderEpoch())
	requireEpochEnd(t, l, 0, 0, -1)
	requireEpochEnd(t, l, 1, 1, 4)
	requireEpochEnd(t, l, 2, 2, 9)
	requireEpochEnd(t, l, 3, 3, 14)

	require.NoError(t, l.Truncate(7))

	require.Equal(t, int64(6), l.NewestOffset())
	require.Equal(t, 2, len(l.leaderEpochCache.epochOffsets))
	require.Equal(t, uint64(2), l.LastLeaderEpoch())
	requireEpochEnd(t, l, 1, 1, 4)
	requireEpochEnd(t, l, 2, 2, 6)
	requireEpochEnd(t, l, 3, 2, 6)

	// Truncating past the end leaves messages alone but drops epochs that
	// start at or after the offset.
	require.NoError(t, l.leaderEpochCache.Assign(9, 8))
	require.NoError(t, l.Truncate(8))
	require.Equal(t, int64(6), l.NewestOffset())
	require.Equal(t, 2, len(l.leaderEpochCache.epochOffsets))
	require.Equal(t, uint64(2), l.LastLeaderEpoch())
}

// Ensure a version 0 leader epoch checkpoint is discarded when the log opens
// and the cache is rebuilt from the messages, with every epoch starting at its
// first message.
func TestLeaderEpochCheckpointV0Rebuilt(t *testing.T) {
	dir := tempDir(t)
	defer remove(t, dir)
	opts := Options{Path: dir, MaxSegmentBytes: 64}
	l, err := New(opts)
	require.NoError(t, err)
	for i, epoch := range []uint64{1, 1, 4, 4, 4, 9} {
		_, err := l.Append([]*Message{{
			Value: []byte(strconv.Itoa(i)), Timestamp: time.Now().UnixNano(), LeaderEpoch: epoch,
		}})
		require.NoError(t, err)
	}
	require.NoError(t, l.Close())

	// What an earlier leader wrote: epochs it led start one offset early.
	path := filepath.Join(dir, leaderEpochFileName)
	require.NoError(t, os.WriteFile(path, []byte("0\n3\n1 -1\n4 1\n9 4\n"), 0o644))

	l2, err := New(opts)
	require.NoError(t, err)
	cl := l2.(*commitLog)
	defer cl.Close()
	requireEpochEnd(t, cl, 1, 1, 1)
	requireEpochEnd(t, cl, 4, 4, 4)
	requireEpochEnd(t, cl, 9, 9, 5)
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "1\n3\n1 0\n4 2\n9 5\n", string(b))
}

// Ensure NotifyLEO returns a closed channel when the given offset is not the
// current log end offset.
func TestNotifyLEOMismatch(t *testing.T) {
	l, cleanup := setup(t)
	defer l.Close()
	defer cleanup()

	// Add some messages.
	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{
			Value:       []byte(strconv.Itoa(i)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 1,
		}})
		require.NoError(t, err)
	}

	// Get current log end offset and then add another message.
	leo := l.NewestOffset()
	_, err := l.Append([]*Message{{
		Value:       []byte(strconv.Itoa(5)),
		Timestamp:   time.Now().UnixNano(),
		LeaderEpoch: 1,
	}})
	require.NoError(t, err)

	// Notify LEO should return a closed channel because the LEO is different
	// than the expected LEO.
	waiter := struct{}{}
	ch := l.NotifyLEO(waiter, leo)
	select {
	case <-ch:
	default:
		t.Fatalf("Expected closed channel")
	}
}

// Ensure NotifyLEO returns a channel that is closed once more data is written
// to the log past the log end offset.
func TestNotifyLEONewData(t *testing.T) {
	l, cleanup := setupWithOptions(t, Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 256,
	})
	defer l.Close()
	defer cleanup()

	// Add some messages.
	for i := 0; i < 5; i++ {
		_, err := l.Append([]*Message{{
			Value:       []byte(strconv.Itoa(i)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 1,
		}})
		require.NoError(t, err)
	}

	// Get current log end offset.
	leo := l.NewestOffset()

	// Register a waiter.
	waiter := struct{}{}
	ch := l.NotifyLEO(waiter, leo)

	select {
	case <-ch:
		t.Fatalf("Unexpected channel close")
	default:
	}

	// Add another message.
	_, err := l.Append([]*Message{{
		Value:       []byte(strconv.Itoa(5)),
		Timestamp:   time.Now().UnixNano(),
		LeaderEpoch: 1,
	}})
	require.NoError(t, err)

	select {
	case <-ch:
	default:
		t.Fatalf("Expected channel to close")
	}
}

// Ensure NotifyLEO returns the same channel if the waiter is already
// registered in the log.
func TestNotifyLEOIdempotent(t *testing.T) {
	l, cleanup := setupWithOptions(t, Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 256,
	})
	defer l.Close()
	defer cleanup()

	// Get current log end offset.
	leo := l.NewestOffset()

	// Register a waiter.
	waiter := struct{}{}
	ch1 := l.NotifyLEO(waiter, leo)

	// Register the same waiter again. This should return the same channel.
	ch2 := l.NotifyLEO(waiter, leo)

	require.Equal(t, ch1, ch2)
}

// Ensure when SetReadonly is called with true on a log, Append returns
// ErrCommitLogReadonly. When SetReadonly is called with false, Appends
// succeed.
func TestSetReadonlyAppend(t *testing.T) {
	l, cleanup := setupWithOptions(t, Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 256,
	})
	defer l.Close()
	defer cleanup()

	require.False(t, l.IsReadonly())

	l.SetReadonly(true)
	require.True(t, l.IsReadonly())

	_, err := l.Append(msgs)
	require.Equal(t, ErrCommitLogReadonly, err)

	l.SetReadonly(false)
	require.False(t, l.IsReadonly())

	_, err = l.Append(msgs)
	require.NoError(t, err)
}

// Ensure when SetReadonly is called with true on a log, committed readers
// receive ErrCommitLogReadonly once they reach the LEO.
func TestSetReadonlyReadToLEO(t *testing.T) {
	l, cleanup := setupWithOptions(t, Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 256,
	})
	defer l.Close()
	defer cleanup()

	_, err := l.Append(msgs)
	require.NoError(t, err)
	r, err := l.NewReader(0, false)
	require.NoError(t, err)
	l.SetHighWatermark(4)

	l.SetReadonly(true)

	headers := make([]byte, 28)
	for range msgs {
		_, _, _, _, err := r.ReadMessage(context.Background(), headers)
		require.NoError(t, err)
	}

	_, _, _, _, err = r.ReadMessage(context.Background(), headers)
	require.Equal(t, ErrCommitLogReadonly, err)
}

// Ensure when SetReadonly is called with true on a log, committed readers
// waiting for the HW to advance do not receive ErrCommitLogReadonly when the
// HW is less than the LEO.
func TestSetReadonlyDoNotWakeHWLessThanLEO(t *testing.T) {
	l, cleanup := setupWithOptions(t, Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 256,
	})
	defer l.Close()
	defer cleanup()

	_, err := l.Append(msgs)
	require.NoError(t, err)
	r, err := l.NewReader(0, false)
	require.NoError(t, err)

	go func() {
		time.Sleep(5 * time.Millisecond)
		l.SetReadonly(true)
		l.SetHighWatermark(4)
	}()

	headers := make([]byte, 28)
	for range msgs {
		_, _, _, _, err := r.ReadMessage(context.Background(), headers)
		require.NoError(t, err)
	}
}

// Ensure when SetReadonly is called with true on a log, committed readers
// waiting for the HW to advance receive ErrCommitLogReadonly when the HW is
// caught up to the LEO.
func TestSetReadonlyWakeHWEqualsLEO(t *testing.T) {
	l, cleanup := setupWithOptions(t, Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 256,
	})
	defer l.Close()
	defer cleanup()

	r, err := l.NewReader(0, false)
	require.NoError(t, err)

	go func() {
		time.Sleep(5 * time.Millisecond)
		l.SetReadonly(true)
	}()

	headers := make([]byte, 28)
	_, _, _, _, err = r.ReadMessage(context.Background(), headers)
	require.Equal(t, ErrCommitLogReadonly, err)
}

func setup(t require.TestingT) (*commitLog, func()) {
	opts := Options{
		Path:            tempDir(t),
		MaxSegmentBytes: 6,
		MaxLogBytes:     30,
	}
	return setupWithOptions(t, opts)
}

func setupWithOptions(t require.TestingT, opts Options) (*commitLog, func()) {
	l, err := New(opts)
	require.NoError(t, err)
	return l.(*commitLog), func() {
		l.Close()
		remove(t, opts.Path)
	}
}

func tempDir(t require.TestingT) string {
	p, err := os.MkdirTemp("", "lift_")
	require.NoError(t, err)
	return p
}

func remove(t require.TestingT, path string) {
	require.NoError(t, os.RemoveAll(path))
}

// Ensure Truncate refuses to operate on a closed log. Truncating a closed log
// can't read the closed segment's index, so it would replace the segment with
// an empty one and destroy its data.
func TestTruncateClosedLog(t *testing.T) {
	path := tempDir(t)
	defer remove(t, path)
	l, err := New(Options{Path: path, MaxSegmentBytes: 1024})
	require.NoError(t, err)

	for i := 0; i < 10; i++ {
		_, err := l.Append([]*Message{{
			Value:       []byte(strconv.Itoa(i)),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: 1,
		}})
		require.NoError(t, err)
	}
	require.NoError(t, l.Close())

	require.Equal(t, ErrCommitLogClosed, l.Truncate(5))

	// Reopen and verify nothing was lost.
	l, err = New(Options{Path: path, MaxSegmentBytes: 1024})
	require.NoError(t, err)
	defer l.Close()
	require.Equal(t, int64(9), l.NewestOffset())
}

func appendEpochs(t *testing.T, l CommitLog, epochs ...uint64) {
	for _, epoch := range epochs {
		_, err := l.Append([]*Message{{
			Key:         []byte(strconv.Itoa(int(l.NewestOffset() + 1))),
			Value:       []byte("v"),
			Timestamp:   time.Now().UnixNano(),
			LeaderEpoch: epoch,
		}})
		require.NoError(t, err)
	}
}

// Ensure NewLeaderEpoch assigns the epoch at the next offset, so answers about
// earlier epochs are fixed before the new leader writes anything, and that
// it ignores epochs that aren't newer.
func TestNewLeaderEpoch(t *testing.T) {
	l, cleanup := setupWithOptions(t, Options{Path: tempDir(t), MaxSegmentBytes: 64})
	defer l.Close()
	defer cleanup()

	appendEpochs(t, l, 3, 3, 3)
	require.NoError(t, l.NewLeaderEpoch(7))
	requireEpochEnd(t, l, 3, 3, 2)
	requireEpochEnd(t, l, 7, 7, 2)
	requireEpochEnd(t, l, 100, 7, 2)

	// The leader's first write in the epoch doesn't change the answers about
	// earlier epochs.
	appendEpochs(t, l, 7, 7)
	requireEpochEnd(t, l, 3, 3, 2)
	requireEpochEnd(t, l, 7, 7, 4)

	require.NoError(t, l.NewLeaderEpoch(7))
	require.NoError(t, l.NewLeaderEpoch(5))
	require.Equal(t, 2, len(l.leaderEpochCache.epochOffsets))
}

// Ensure a replica appending a range with offset gaps (fetched from a
// compacted leader) assigns a new epoch after its previous message, not at
// the epoch's first message it received.
func TestAppendMessageSetEpochAfterGap(t *testing.T) {
	src, cleanupSrc := setupWithOptions(t, Options{Path: tempDir(t), MaxSegmentBytes: 1 << 20})
	defer src.Close()
	defer cleanupSrc()
	appendEpochs(t, src, 1, 1, 1, 2, 2, 2, 2, 3)

	dst, cleanupDst := setupWithOptions(t, Options{Path: tempDir(t), MaxSegmentBytes: 1 << 20})
	defer dst.Close()
	defer cleanupDst()

	// Copy offsets 0..1 and 5..7: epoch 2's first messages (3, 4) and the
	// last epoch-1 message (2) are missing, as after compaction.
	r, err := src.NewReader(0, true)
	require.NoError(t, err)
	headers := make([]byte, msgSetHeaderLen)
	for i := 0; i < 8; i++ {
		m, offset, _, _, err := r.ReadMessage(context.Background(), headers)
		require.NoError(t, err)
		if offset >= 2 && offset <= 4 {
			continue
		}
		_, err = dst.AppendMessageSet(append(append([]byte{}, headers...), m...))
		require.NoError(t, err)
	}
	// Epoch 2 starts after offset 1 (the gap's start), not at 5.
	requireEpochEnd(t, dst, 1, 1, 1)
	requireEpochEnd(t, dst, 2, 2, 6)
	requireEpochEnd(t, dst, 3, 3, 7)
}

// Ensure reopening a compacted log doesn't move the start of an epoch whose
// first messages were compacted away.
func TestReopenCompactedLogKeepsEpochStart(t *testing.T) {
	msg := func(i int, epoch uint64) []*Message {
		return []*Message{{
			Key: []byte(fmt.Sprintf("k%d", i%8)), Value: []byte(fmt.Sprintf("%02d", i)),
			Timestamp: 1, LeaderEpoch: epoch,
		}}
	}
	// Size segments to hold exactly 8 messages.
	probeDir := tempDir(t)
	defer remove(t, probeDir)
	probe, err := New(Options{Path: probeDir})
	require.NoError(t, err)
	_, err = probe.Append(msg(0, 1))
	require.NoError(t, err)
	size := probe.(*commitLog).activeSegment().Position()
	require.NoError(t, probe.Close())

	dir := tempDir(t)
	defer remove(t, dir)
	opts := Options{Path: dir, MaxSegmentBytes: 8 * size, Compact: true}
	l, err := New(opts)
	require.NoError(t, err)
	// Segment 1: epoch 3 at 0..3, epoch 5 at 4..7. Segment 2 supersedes keys
	// of 0..5, so compaction leaves only 6 and 7 in segment 1.
	for i := 0; i < 14; i++ {
		epoch := uint64(5)
		if i < 4 {
			epoch = 3
		}
		_, err := l.Append(msg(i, epoch))
		require.NoError(t, err)
	}
	require.Equal(t, int64(8), l.(*commitLog).Segments()[1].BaseOffset)
	l.SetHighWatermark(l.NewestOffset())
	require.NoError(t, l.Clean())
	require.Equal(t, int64(6), l.OldestOffset())
	requireEpochEnd(t, l.(*commitLog), 3, 3, 3)
	require.NoError(t, l.Close())

	l2, err := New(opts)
	require.NoError(t, err)
	defer l2.Close()
	requireEpochEnd(t, l2.(*commitLog), 3, 3, 3)
	requireEpochEnd(t, l2.(*commitLog), 5, 5, 13)
}

// Ensure repairLeaderEpochs rebuilds the same epoch starts as appending did,
// across many segments and epochs (it binary-searches segments for epoch
// changes), including epochs whose first messages were compacted away.
func TestRepairLeaderEpochsMatchesAppend(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for round := 0; round < 20; round++ {
		dir := tempDir(t)
		opts := Options{Path: dir, MaxSegmentBytes: int64(64 + rng.Intn(400)), Compact: true}
		l, err := New(opts)
		require.NoError(t, err)
		cl := l.(*commitLog)
		epoch := uint64(1 + rng.Intn(3))
		for i := 0; i < 200; i++ {
			if rng.Intn(15) == 0 {
				epoch += uint64(1 + rng.Intn(4))
			}
			_, err := l.Append([]*Message{{
				Key: []byte(strconv.Itoa(rng.Intn(20))), Value: []byte("v"),
				Timestamp: time.Now().UnixNano(), LeaderEpoch: epoch,
			}})
			require.NoError(t, err)
		}
		if round%2 == 0 {
			l.SetHighWatermark(l.NewestOffset())
			require.NoError(t, l.Clean())
		}
		want := cl.leaderEpochCache.epochOffsets
		require.NoError(t, l.Close())

		// Drop the checkpoint (or keep only its first entries) and reopen.
		path := filepath.Join(dir, leaderEpochFileName)
		keep := rng.Intn(len(want) + 1)
		content := fmt.Sprintf("1\n%d\n", keep)
		for _, e := range want[:keep] {
			content += fmt.Sprintf("%d %d\n", e.leaderEpoch, e.startOffset)
		}
		require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
		l2, err := New(opts)
		require.NoError(t, err)
		got := l2.(*commitLog).leaderEpochCache.epochOffsets
		// Kept entries stay as they were; the rest are rebuilt from the log
		// (epochs whose messages were all compacted can't be recovered).
		expected := append([]*epochOffset{}, want[:keep]...)
		for _, e := range rebuiltEpochs(t, l2.(*commitLog)) {
			if keep == 0 || e.leaderEpoch > want[keep-1].leaderEpoch {
				// No earlier than the latest epoch's start (it may have lost
				// all its messages to compaction).
				if n := len(expected); n > 0 && e.startOffset < expected[n-1].startOffset {
					e.startOffset = expected[n-1].startOffset
				}
				expected = append(expected, e)
			}
		}
		require.Equal(t, fmtEpochs(expected), fmtEpochs(got), "round %d keep %d of %s", round, keep, fmtEpochs(want))
		// Against what appending recorded: the same without compaction; with
		// it, no epoch starts later than appending had it (earlier is the
		// safe direction: followers truncate more, never less).
		if round%2 == 1 {
			require.Equal(t, fmtEpochs(want), fmtEpochs(got), "round %d keep %d", round, keep)
		}
		for _, g := range got {
			for _, w := range want {
				if w.leaderEpoch == g.leaderEpoch {
					require.LessOrEqual(t, g.startOffset, w.startOffset,
						"round %d: epoch %d starts later than appended", round, g.leaderEpoch)
				}
			}
		}
		require.NoError(t, l2.Close())
		remove(t, dir)
	}
}

// rebuiltEpochs reads the whole log and returns each epoch with a message in
// it, starting after the previous message (the first at the log's start).
func rebuiltEpochs(t *testing.T, l *commitLog) []*epochOffset {
	r, err := l.NewReader(0, true)
	require.NoError(t, err)
	headers := make([]byte, msgSetHeaderLen)
	var epochs []*epochOffset
	prev := l.segments[0].BaseOffset - 1
	for prev < l.NewestOffset() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, offset, _, epoch, err := r.ReadMessage(ctx, headers)
		cancel()
		require.NoError(t, err)
		if len(epochs) == 0 || epoch > epochs[len(epochs)-1].leaderEpoch {
			epochs = append(epochs, &epochOffset{leaderEpoch: epoch, startOffset: prev + 1})
		}
		prev = offset
	}
	return epochs
}

func fmtEpochs(epochs []*epochOffset) string {
	var b strings.Builder
	for _, e := range epochs {
		fmt.Fprintf(&b, "%d@%d ", e.leaderEpoch, e.startOffset)
	}
	return b.String()
}
