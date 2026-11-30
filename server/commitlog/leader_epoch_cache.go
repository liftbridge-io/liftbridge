package commitlog

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	pkgErrors "github.com/pkg/errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"

	"github.com/dustin/go-humanize/english"
	atomic_file "github.com/natefinch/atomic"

	"github.com/liftbridge-io/liftbridge/server/logger"
)

const (
	leaderEpochFileName = "leader-epoch-checkpoint"
	// leaderEpochFileV0 recorded the start offset of epochs assigned by a
	// new leader as the offset before their first message, and of replicated
	// epochs as their first message's offset. Such files are discarded on
	// load and the cache is rebuilt from the log.
	leaderEpochFileV0 = 0
	// leaderEpochFileV1 records every epoch's start offset as the offset
	// after the previous epoch's last message (the epoch's first message's
	// offset unless compaction removed it).
	leaderEpochFileV1 = 1
)

// epochOffset contains the start offset for a given leader epoch.
type epochOffset struct {
	leaderEpoch uint64
	startOffset int64
}

type leaderEpochCache struct {
	epochOffsets   []*epochOffset
	mu             sync.RWMutex
	checkpointFile string
	name           string
	log            logger.Logger
}

func newLeaderEpochCacheNoFile(name string, log logger.Logger) *leaderEpochCache {
	return &leaderEpochCache{
		epochOffsets: []*epochOffset{},
		log:          log,
		name:         name,
	}
}

func newLeaderEpochCache(name, path string, log logger.Logger) (*leaderEpochCache, error) {
	var (
		file   = filepath.Join(path, leaderEpochFileName)
		epochs = []*epochOffset{}
	)
	discarded := false
	if _, err := os.Stat(file); err == nil {
		// Load epoch offsets from file.
		f, err := os.Open(file)
		if err != nil {
			return nil, pkgErrors.Wrap(err, "failed to open leader epoch offsets file")
		}
		var version int
		version, epochs, err = readLeaderEpochOffsets(f)
		f.Close()
		if err != nil {
			return nil, pkgErrors.Wrap(err, "failed to read leader epoch offsets file")
		}
		if version == leaderEpochFileV0 {
			// Its start offsets mix two conventions, so they can't be
			// trusted. The log rebuilds the cache from its messages.
			log.Warnf("Discarding version %d leader epoch file for log %s; "+
				"it will be rebuilt from the log", version, name)
			epochs = []*epochOffset{}
			discarded = true
		}
	}
	cache := &leaderEpochCache{
		epochOffsets:   epochs,
		checkpointFile: file,
		log:            log,
		name:           name,
	}
	if discarded {
		if err := cache.flush(); err != nil {
			return nil, pkgErrors.Wrap(err, "failed to rewrite leader epoch offsets file")
		}
	}
	return cache, nil
}

// Assign the given leader epoch to the given offset. Once assigned, an epoch
// cannot be reassigned.
func (l *leaderEpochCache) Assign(epoch uint64, offset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.assign(epoch, offset)
}

// epochEnd returns the largest cached leader epoch at most the given one and
// the start offset of the epoch after it, or -1 if it's the latest epoch (its
// end is the log end). If no cached epoch is at most the given one, it returns
// epoch 0 and the first cached epoch's start offset. ok is false if the cache
// is empty.
func (l *leaderEpochCache) epochEnd(epoch uint64) (uint64, int64, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(l.epochOffsets) == 0 {
		return 0, 0, false
	}
	// Index of the first epoch greater than the given one.
	i := sort.Search(len(l.epochOffsets), func(i int) bool {
		return l.epochOffsets[i].leaderEpoch > epoch
	})
	if i == 0 {
		return 0, l.epochOffsets[0].startOffset, true
	}
	if i == len(l.epochOffsets) {
		return l.epochOffsets[i-1].leaderEpoch, -1, true
	}
	return l.epochOffsets[i-1].leaderEpoch, l.epochOffsets[i].startOffset, true
}

// LastLeaderEpoch returns the latest leader epoch for the log.
func (l *leaderEpochCache) LastLeaderEpoch() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.latestEpoch()
}

// ClearLatest removes all leader epoch entries from the cache with start
// offsets greater than or equal to the given offset.
func (l *leaderEpochCache) ClearLatest(offset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if offset > l.latestOffset() {
		return nil
	}
	filtered := make([]*epochOffset, 0, len(l.epochOffsets))
	for _, epoch := range l.epochOffsets {
		if epoch.startOffset < offset {
			filtered = append(filtered, epoch)
		}
	}
	removed := len(l.epochOffsets) - len(filtered)
	l.epochOffsets = filtered
	err := l.flush()
	if err == nil {
		l.log.Debugf("Removed latest %s from leader epoch cache based on passed offset %d "+
			"leaving %d in epoch file for log %s",
			english.Plural(removed, "entry", ""), offset, len(l.epochOffsets), l.name)
	}
	return pkgErrors.Wrap(err, "failed to flush epoch offsets")
}

// ClearEarliest searches for the oldest leader epoch < offset, updates the
// saved epoch offset to the given offset, then removes any previous epoch
// entries.
func (l *leaderEpochCache) ClearEarliest(offset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.earliestOffset() >= offset {
		return nil
	}
	var (
		earliest = make([]*epochOffset, 0, len(l.epochOffsets))
		removed  = 0
	)
	for _, epoch := range l.epochOffsets {
		if epoch.startOffset < offset {
			earliest = append(earliest, epoch)
			removed++
		}
	}
	if len(earliest) == 0 {
		return nil
	}
	l.epochOffsets = l.epochOffsets[removed:]
	// If the offset is less than the earliest offset remaining, add
	// previous epoch back but with an updated offset.
	if offset < l.earliestOffset() || len(l.epochOffsets) == 0 {
		l.epochOffsets = append([]*epochOffset{{
			leaderEpoch: earliest[len(earliest)-1].leaderEpoch,
			startOffset: offset,
		}}, l.epochOffsets...)
		removed--
	}
	err := l.flush()
	if err == nil {
		l.log.Debugf("Removed earliest %s from leader epoch cache based on passed offset %d "+
			"leaving %d in epoch file for log %s",
			english.Plural(removed, "entry", ""), offset, len(l.epochOffsets), l.name)
	}
	return pkgErrors.Wrap(err, "failed to flush epoch offsets")
}

func (l *leaderEpochCache) earliestOffset() int64 {
	if len(l.epochOffsets) == 0 {
		return -1
	}
	return l.epochOffsets[0].startOffset
}

func (l *leaderEpochCache) latestEpoch() uint64 {
	if len(l.epochOffsets) == 0 {
		return 0
	}
	return l.epochOffsets[len(l.epochOffsets)-1].leaderEpoch
}

func (l *leaderEpochCache) latestOffset() int64 {
	if len(l.epochOffsets) == 0 {
		return -1
	}
	return l.epochOffsets[len(l.epochOffsets)-1].startOffset
}

func (l *leaderEpochCache) findEpoch(epoch uint64) *epochOffset {
	i := sort.Search(len(l.epochOffsets), func(i int) bool {
		return l.epochOffsets[i].leaderEpoch >= epoch
	})
	if i < len(l.epochOffsets) {
		return l.epochOffsets[i]
	}
	return nil
}

// AssignAfterGap assigns a new leader epoch whose first message follows a gap
// (offsets removed by compaction) at the gap's start, offset, but no earlier
// than the latest cached epoch's start: that epoch may have lost all its
// messages to compaction, and epochs can't start before earlier ones.
func (l *leaderEpochCache) AssignAfterGap(epoch uint64, offset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if latest := l.latestOffset(); offset < latest {
		offset = latest
	}
	return l.assign(epoch, offset)
}

func (l *leaderEpochCache) assign(epoch uint64, offset int64) error {
	var (
		latestEpoch  = l.latestEpoch()
		latestOffset = l.latestOffset()
	)
	if epoch > latestEpoch && offset >= latestOffset {
		l.epochOffsets = append(l.epochOffsets, &epochOffset{
			leaderEpoch: epoch,
			startOffset: offset,
		})
		if err := l.flush(); err != nil {
			return pkgErrors.Wrap(err, "failed to flush epoch offsets")
		}
		l.log.Debugf("Updated log leader epoch. %s. Cache now contains %s.",
			l.epochChangeMsg(epoch, latestEpoch, offset, latestOffset),
			english.Plural(len(l.epochOffsets), "entry", ""))
	} else {
		l.warn(epoch, latestEpoch, offset, latestOffset)
	}
	return nil
}

// flush writes the cached epoch offsets to disk in the following format
// (version 1):
//
// version
// num_entries
// leader_epoch start_offset
// leader_epoch start_offset
// ...
func (l *leaderEpochCache) flush() error {
	if l.checkpointFile == "" {
		return nil
	}
	b := new(bytes.Buffer)
	if _, err := b.WriteString(fmt.Sprintf("%d\n", leaderEpochFileV1)); err != nil {
		return err
	}
	if _, err := b.WriteString(fmt.Sprintf("%d\n", len(l.epochOffsets))); err != nil {
		return err
	}
	for _, epoch := range l.epochOffsets {
		if _, err := b.WriteString(fmt.Sprintf("%d %d\n", epoch.leaderEpoch, epoch.startOffset)); err != nil {
			return err
		}
	}
	fsOp("checkpoint", l.checkpointFile)
	return atomic_file.WriteFile(l.checkpointFile, b)
}

func (l *leaderEpochCache) warn(epoch, latestEpoch uint64, offset, latestOffset int64) {
	if epoch < l.latestEpoch() {
		l.log.Warnf("Received log leader epoch assignment for an epoch < latest epoch. "+
			"This implies messages have arrived out of order. %s",
			l.epochChangeMsg(epoch, latestEpoch, offset, latestOffset))
	} else if offset < l.latestOffset() {
		l.log.Warnf("Received log leader epoch assignment for an offset < latest offset "+
			"for the most recently stored leader epoch. This implies messages have arrived out of order. %s",
			l.epochChangeMsg(epoch, latestEpoch, offset, latestOffset))
	}
}

func (l *leaderEpochCache) epochChangeMsg(newEpoch, lastEpoch uint64, newOffset, lastOffset int64) string {
	return fmt.Sprintf("New: {epoch:%d, offset:%d}, Previous: {epoch:%d, offset:%d} for log %s",
		newEpoch, newOffset, lastEpoch, lastOffset, l.name)
}

// readLeaderEpochOffsets reads the contents of the leader epoch checkpoint
// file, which is of the following form:
//
// Format (v0 and v1; they differ in what start offsets mean):
// version
// num_entries
// leader_epoch start_offset
// leader_epoch start_offset
// ...
func readLeaderEpochOffsets(file io.Reader) (int, []*epochOffset, error) {
	scanner := bufio.NewScanner(file)
	scanner.Split(bufio.ScanWords)
	if !scanner.Scan() {
		return 0, nil, errors.New("missing version")
	}
	version, err := strconv.Atoi(scanner.Text())
	if err != nil {
		return 0, nil, pkgErrors.Wrap(err, "invalid file version value")
	}
	if version > leaderEpochFileV1 {
		return 0, nil, fmt.Errorf("unknown version: %d", version)
	}
	if !scanner.Scan() {
		return 0, nil, errors.New("missing number of entries")
	}
	numEntries, err := strconv.Atoi(scanner.Text())
	if err != nil {
		return 0, nil, pkgErrors.Wrap(err, "invalid entries count value")
	}

	var (
		epochs       = make(map[uint64]int64)
		epochOffsets = []*epochOffset{}
	)

	for scanner.Scan() {
		leaderEpoch, err := strconv.ParseInt(scanner.Text(), 10, 64)
		if err != nil {
			return 0, nil, pkgErrors.Wrap(err, "invalid leader epoch value")
		}
		if !scanner.Scan() {
			return 0, nil, errors.New("missing start offset for epoch")
		}
		startOffset, err := strconv.ParseInt(scanner.Text(), 10, 64)
		if err != nil {
			return 0, nil, pkgErrors.Wrap(err, "invalid epoch start offset value")
		}

		if _, ok := epochs[uint64(leaderEpoch)]; ok {
			// Duplicate entry.
			return 0, nil, fmt.Errorf("duplicate leader epoch %d", leaderEpoch)
		}
		epochs[uint64(leaderEpoch)] = startOffset
		epochOffsets = append(epochOffsets, &epochOffset{
			leaderEpoch: uint64(leaderEpoch),
			startOffset: startOffset,
		})
	}

	if numEntries != len(epochOffsets) {
		return 0, nil, fmt.Errorf("expected %s, got %d",
			english.Plural(numEntries, "entry", ""), len(epochOffsets))
	}

	return version, epochOffsets, nil
}
