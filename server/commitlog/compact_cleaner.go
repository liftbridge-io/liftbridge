package commitlog

import (
	"io"
	"sync"
	"time"

	"github.com/pkg/errors"

	"github.com/liftbridge-io/liftbridge/server/logger"
)

const defaultCompactMaxGoroutines = 10

// compactCleanerOptions contains configuration settings for the
// compactCleaner.
type compactCleanerOptions struct {
	Logger        logger.Logger
	Name          string
	MaxGoroutines int
}

// compactCleaner implements the compaction policy which replaces segments with
// compacted ones, i.e. retaining only the last message for a given key.
type compactCleaner struct {
	compactCleanerOptions
}

// NewCompactCleaner returns a new cleaner which performs log compaction by
// rewriting segments such that they contain only the last message for a given
// key.
func newCompactCleaner(opts compactCleanerOptions) *compactCleaner {
	if opts.MaxGoroutines == 0 {
		opts.MaxGoroutines = defaultCompactMaxGoroutines
	}
	return &compactCleaner{opts}
}

// compactCommit installs a cleaned segment in place of the original one
// (empty: the original is removed), given the original's position when it was
// scanned. It returns the resulting segment, nil if removed. An error stops
// the compaction.
type compactCommit func(old, cleaned *segment, scanned int64) (*segment, error)

// replaceSegment is a compactCommit that only replaces the files.
func replaceSegment(old, cleaned *segment, _ int64) (*segment, error) {
	if cleaned.IsEmpty() {
		return nil, cleanupEmptySegment(cleaned, old)
	}
	if err := cleaned.Replace(old); err != nil {
		return nil, err
	}
	return cleaned, nil
}

// Compact performs log compaction by rewriting segments such that they contain
// only the last message for a given key. Compaction is applied to all segments
// up to but excluding the active (last) segment or the provided HW, whichever
// comes first. This returns the compacted segments.
func (c *compactCleaner) Compact(hw int64, segments []*segment) ([]*segment, error) {
	return c.compactWith(hw, segments, nil, replaceSegment)
}

// compactWith compacts the segments, installing each cleaned segment with
// commit. If live is set, segments it reports as no longer part of the log
// (e.g. truncated away meanwhile) are left alone, and a failure to read one
// isn't an error.
func (c *compactCleaner) compactWith(hw int64, segments []*segment, live func(*segment) bool,
	commit compactCommit) ([]*segment, error) {
	if len(segments) <= 1 {
		return segments, nil
	}

	c.Logger.Debugf("Compacting log %s", c.Name)
	before := time.Now()
	compacted, removed, err := c.compact(hw, segments, live, commit)
	if err == nil {
		c.Logger.Debugf("Finished compacting log %s\n"+
			"\tMessages Removed: %d\n"+
			"\tSegments: %d -> %d\n"+
			"\tDuration: %s",
			c.Name, removed, len(segments), len(compacted), time.Since(before))
	}

	return compacted, errors.Wrap(err, "failed to compact log")

}

type keyOffset struct {
	sync.RWMutex
	offset int64
}

func (k *keyOffset) set(offset int64) {
	k.Lock()
	if offset > k.offset {
		k.offset = offset
	}
	k.Unlock()
}

func (k *keyOffset) get() int64 {
	k.RLock()
	defer k.RUnlock()
	return k.offset
}

func (c *compactCleaner) compact(hw int64, segments []*segment, live func(*segment) bool,
	commit compactCommit) ([]*segment, int, error) {
	// Compact messages up to the last segment or HW, whichever is first, by
	// scanning keys and retaining only the latest.
	// TODO: Implement option for configuring minimum compaction lag.
	var (
		compacted = make([]*segment, 0, len(segments))
		removed   = 0
	)
	keyOffsets, err := c.scanKeys(hw, segments, live)
	if err != nil {
		return nil, 0, err
	}

	// Write new segments. Skip the last segment since we will not compact it.
	// TODO: Join segments that are below the bytes limit.
	for _, seg := range segments[:len(segments)-1] {
		if live != nil && !live(seg) {
			compacted = append(compacted, seg)
			continue
		}
		cleaned, msgsRemoved, err := c.cleanSegment(seg, keyOffsets, hw, live, commit)
		if err != nil {
			return nil, 0, err
		}
		if cleaned != nil {
			compacted = append(compacted, cleaned)
		}
		removed += msgsRemoved
	}

	// Add the last segment back in to the compacted list.
	compacted = append(compacted, segments[len(segments)-1])

	return compacted, removed, nil
}

func (c *compactCleaner) cleanSegment(seg *segment, keyOffsets *sync.Map, hw int64, live func(*segment) bool,
	commit compactCommit) (*segment, int, error) {

	// A cleaned segment left by an interrupted run would be appended to.
	if err := removeSegmentFiles(seg.path, seg.BaseOffset, cleanedSuffix); err != nil {
		return nil, 0, err
	}
	cleaned, err := seg.Cleaned()
	if err != nil {
		return nil, 0, err
	}
	var (
		scanned = seg.Position()
		ss      = newSegmentScanner(seg)
		removed = 0
	)
	for {
		ms, _, err := ss.Scan()
		if err == io.EOF {
			break
		}
		if err != nil {
			// Not the end of the segment (e.g. it was closed): never
			// install a partial copy.
			cleaned.Delete() // nolint: errcheck
			if live != nil && !live(seg) {
				return seg, 0, nil // Truncated away meanwhile
			}
			return nil, removed, err
		}
		var (
			offset       = ms.Offset()
			key          = ms.Message().Key()
			latest, ok   = keyOffsets.Load(string(key))
			latestOffset int64
		)
		if ok {
			latestOffset = latest.(*keyOffset).get()
		}

		// Retain all messages with no keys and last message for each key.
		// Also retain all messages after the HW.
		if key == nil || offset == latestOffset || offset >= hw {
			entries := entriesForMessageSet(cleaned.Position(), ms)
			if err := cleaned.WriteMessageSet(ms, entries); err != nil {
				cleaned.Delete() // nolint: errcheck
				return nil, removed, err
			}
		} else {
			removed++
		}
	}

	if removed == 0 && !cleaned.IsEmpty() {
		// Nothing to compact: keep the segment.
		return seg, 0, cleaned.Delete()
	}
	// Flush the copy before installing it (installing may hold the log
	// lock).
	if err := cleaned.Close(); err != nil {
		cleaned.Delete() // nolint: errcheck
		return nil, removed, err
	}
	installed, err := commit(seg, cleaned, scanned)
	if err != nil {
		return nil, removed, err
	}
	return installed, removed, nil
}

func (c *compactCleaner) scanKeys(hw int64, segments []*segment, live func(*segment) bool) (*sync.Map, error) {
	var (
		wg            sync.WaitGroup
		keyOffsets    = new(sync.Map)
		numGoroutines = c.MaxGoroutines
		segmentC      = make(chan *segment, len(segments))
		errMu         sync.Mutex
		firstErr      error
	)
	if len(segments) < numGoroutines {
		numGoroutines = len(segments)
	}
	setErr := func(seg *segment, err error) {
		if live != nil && !live(seg) {
			// Truncated away meanwhile: what it held at or below the
			// HW is still in the segment that replaced it, which was
			// scanned or is newer (a missed key only means less
			// compaction).
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	wg.Add(numGoroutines)
	for i := 0; i < numGoroutines; i++ {
		go c.scanSegments(hw, segmentC, &wg, keyOffsets, setErr)
	}

	for _, seg := range segments {
		segmentC <- seg
	}
	close(segmentC)

	wg.Wait()
	// A missed key would make compaction drop its latest message.
	return keyOffsets, firstErr
}

func (c *compactCleaner) scanSegments(hw int64, ch <-chan *segment, wg *sync.WaitGroup, keyOffsets *sync.Map,
	setErr func(*segment, error)) {

	defer wg.Done()
SEGMENTS:
	for seg := range ch {
		ss := newSegmentScanner(seg)
		for {
			ms, _, err := ss.Scan()
			if err == io.EOF {
				break
			}
			if err != nil {
				setErr(seg, err)
				continue SEGMENTS
			}
			offset := ms.Offset()
			if offset > hw {
				continue SEGMENTS
			}
			curr, loaded := keyOffsets.LoadOrStore(
				string(ms.Message().Key()), &keyOffset{offset: offset})
			if loaded {
				curr.(*keyOffset).set(offset)
			}
		}
	}
}

func cleanupEmptySegment(new, old *segment) error {
	// Delete the new segment if it's empty.
	if err := new.Delete(); err != nil {
		return err
	}
	// Also delete the old segment since it's been compacted. Set the replaced
	// flag since this is in the read path.
	old.Lock()
	old.replaced = true
	old.Unlock()
	return old.Delete()
}
