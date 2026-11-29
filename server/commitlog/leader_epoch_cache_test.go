package commitlog

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// Ensure LeaderEpochCache correctly stores epoch offsets.
func TestLeaderEpochCache(t *testing.T) {
	dir := tempDir(t)
	defer remove(t, dir)

	l, err := newLeaderEpochCache("foo", dir, noopLogger())
	require.NoError(t, err)

	_, _, ok := l.epochEnd(0)
	require.False(t, ok)
	require.Equal(t, uint64(0), l.LastLeaderEpoch())

	require.NoError(t, l.Assign(1, 0))

	epoch, next, ok := l.epochEnd(1)
	require.True(t, ok)
	require.Equal(t, uint64(1), epoch)
	require.Equal(t, int64(-1), next)
	// No epoch <= 0: the given epoch, and the first epoch's start.
	epoch, next, _ = l.epochEnd(0)
	require.Equal(t, uint64(0), epoch)
	require.Equal(t, int64(0), next)

	require.NoError(t, l.Assign(1, 10))

	_, next, _ = l.epochEnd(0)
	require.Equal(t, int64(0), next)

	require.NoError(t, l.Assign(2, 10))
	require.NoError(t, l.Assign(3, 15))
	require.NoError(t, l.Assign(4, 30))
	require.NoError(t, l.Assign(5, 40))

	require.Equal(t, uint64(5), l.LastLeaderEpoch())

	require.NoError(t, l.ClearLatest(100))

	require.Equal(t, uint64(5), l.LastLeaderEpoch())

	require.NoError(t, l.ClearLatest(20))

	require.Equal(t, uint64(3), l.LastLeaderEpoch())
	require.Equal(t, int64(0), l.earliestOffset())
	require.Equal(t, int64(15), l.latestOffset())

	require.NoError(t, l.ClearEarliest(0))

	require.Equal(t, int64(0), l.earliestOffset())

	require.NoError(t, l.ClearEarliest(15))

	require.Equal(t, int64(15), l.earliestOffset())
	require.Equal(t, int64(15), l.latestOffset())

	require.NoError(t, l.ClearEarliest(16))

	require.Equal(t, int64(16), l.earliestOffset())
	require.Equal(t, int64(16), l.latestOffset())
}

// Ensure readLeaderEpochOffsets can correctly parse leader epoch checkpoint
// files.
func TestReadLeaderEpochOffsets(t *testing.T) {
	dir := tempDir(t)
	defer remove(t, dir)

	l, err := newLeaderEpochCache("foo", dir, noopLogger())
	require.NoError(t, err)

	require.NoError(t, l.Assign(1, 0))
	require.NoError(t, l.Assign(2, 10))
	require.NoError(t, l.Assign(3, 15))
	require.NoError(t, l.Assign(4, 30))
	require.NoError(t, l.Assign(5, 40))

	expected := []*epochOffset{
		{1, 0},
		{2, 10},
		{3, 15},
		{4, 30},
		{5, 40},
	}

	f, err := os.Open(filepath.Join(dir, leaderEpochFileName))
	require.NoError(t, err)

	version, offsets, err := readLeaderEpochOffsets(f)
	require.NoError(t, err)
	require.Equal(t, leaderEpochFileV1, version)
	require.Equal(t, expected, offsets)
}

// Ensure epochEnd finds the largest epoch at most the given one (epochs are
// Raft indices, so not contiguous) and the next epoch's start.
func TestLeaderEpochCacheEpochEnd(t *testing.T) {
	l := newLeaderEpochCacheNoFile("foo", noopLogger())
	require.NoError(t, l.Assign(10, 5))
	require.NoError(t, l.Assign(20, 12))
	require.NoError(t, l.Assign(30, 20))

	for _, tc := range []struct {
		epoch     uint64
		wantEpoch uint64
		wantNext  int64
	}{
		{3, 3, 5},     // before the first epoch
		{10, 10, 12},  // exact
		{15, 10, 12},  // between epochs
		{20, 20, 20},  // exact
		{29, 20, 20},  // between epochs
		{30, 30, -1},  // latest
		{100, 30, -1}, // newer than latest
	} {
		epoch, next, ok := l.epochEnd(tc.epoch)
		require.True(t, ok)
		require.Equal(t, tc.wantEpoch, epoch, "epoch for %d", tc.epoch)
		require.Equal(t, tc.wantNext, next, "next start for %d", tc.epoch)
	}
}

// Ensure a version 0 checkpoint file (mixed start offset conventions) is
// discarded on load and rewritten as version 1.
func TestLeaderEpochCacheDiscardsV0(t *testing.T) {
	dir := tempDir(t)
	defer remove(t, dir)
	path := filepath.Join(dir, leaderEpochFileName)
	require.NoError(t, os.WriteFile(path, []byte("0\n2\n1 0\n2 9\n"), 0o644))

	l, err := newLeaderEpochCache("foo", dir, noopLogger())
	require.NoError(t, err)
	require.Equal(t, uint64(0), l.LastLeaderEpoch())
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "1\n0\n", string(b))

	require.NoError(t, l.Assign(3, 4))
	l2, err := newLeaderEpochCache("foo", dir, noopLogger())
	require.NoError(t, err)
	require.Equal(t, uint64(3), l2.LastLeaderEpoch())
}
