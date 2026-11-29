package commitlog

import (
	"hash/crc32"
	"math"
	"os"

	"github.com/pkg/errors"
	"github.com/tysonmote/gommap"

	"github.com/liftbridge-io/liftbridge/server/logger"
)

// minMessageSize is the smallest encoded message: CRC (4), magic byte (1),
// attributes (1), key length (4), value length (4) and header count (2).
const minMessageSize = 16

// errSegmentCorrupt is returned when opening a segment that was closed
// cleanly but whose contents are invalid, which recovery won't repair by
// discarding data (see segment.recover).
var errSegmentCorrupt = errors.New("segment is corrupt")

// scanRules tells scanValid how to validate offsets and leader epochs.
type scanRules struct {
	// anchored means scanning continues after a verified entry: offsets must
	// follow it contiguously and leader epochs must not decrease. Otherwise
	// (a rebuild from the start of the segment) offsets only need to be at
	// least the base offset and increasing, since compaction leaves gaps, and
	// epoch decreases are tolerated.
	anchored   bool
	prevOffset int64
	prevEpoch  uint64
}

// scanValid reads message sets from the segment's log file starting at the
// given byte position, up to end, and returns an index entry for each valid
// one, stopping at the first invalid one. It returns the position just past
// the last valid message set. A message set is valid if its header and
// message are complete, the message is at least minMessageSize bytes, its CRC
// matches, and its offset (and, when anchored, leader epoch) satisfy rules.
// The header (offset, timestamp, epoch, size) isn't covered by the CRC, hence
// the offset and epoch rules.
func (s *segment) scanValid(pos, end int64, rules scanRules, log logger.Logger) ([]*entry, int64) {
	var (
		entries    []*entry
		header     = make([]byte, msgSetHeaderLen)
		prevOffset = rules.prevOffset
		prevEpoch  = rules.prevEpoch
		first      = true
	)
	for pos+msgSetHeaderLen <= end {
		if _, err := s.log.ReadAt(header, pos); err != nil {
			break
		}
		ms := messageSet(header)
		size := int64(ms.Size())
		if size < minMessageSize || pos+msgSetHeaderLen+size > end {
			break
		}
		if !s.messageCRCValid(pos+msgSetHeaderLen, size) {
			break
		}
		offset, epoch := ms.Offset(), ms.LeaderEpoch()
		if rules.anchored {
			if offset != prevOffset+1 || epoch < prevEpoch {
				break
			}
		} else {
			if offset < s.BaseOffset || (!first && offset <= prevOffset) ||
				offset-s.BaseOffset > math.MaxInt32 {
				break
			}
			if !first && epoch < prevEpoch && log != nil {
				log.Warnf("Leader epoch decreases from %d to %d at offset %d in segment %s",
					prevEpoch, epoch, offset, s.logPath())
			}
		}
		entries = append(entries, &entry{
			Offset:      offset,
			Timestamp:   ms.Timestamp(),
			LeaderEpoch: epoch,
			Position:    pos,
			Size:        int32(msgSetHeaderLen + size),
		})
		prevOffset, prevEpoch, first = offset, epoch, false
		pos += msgSetHeaderLen + size
	}
	return entries, pos
}

// messageCRCValid reports whether the message of the given size at the given
// log position matches its CRC. It reads in fixed-size chunks so a garbage
// size field can't cause a huge allocation.
func (s *segment) messageCRCValid(pos, size int64) bool {
	buf := make([]byte, 64*1024)
	if _, err := s.log.ReadAt(buf[:4], pos); err != nil {
		return false
	}
	expected := encoding.Uint32(buf[:4])
	crc := uint32(0)
	for read := int64(4); read < size; {
		n := int64(len(buf))
		if size-read < n {
			n = size - read
		}
		if _, err := s.log.ReadAt(buf[:n], pos+read); err != nil {
			return false
		}
		crc = crc32.Update(crc, crc32cTable, buf[:n])
		read += n
	}
	return crc == expected
}

// readEntryHeader reads the log header of the message set the given index
// entry points to and reports whether it matches the entry (offset and size,
// and lying within the first end bytes of the log). On a match, the entry's
// LeaderEpoch is filled in from the header (the index doesn't store it).
func (s *segment) readEntryHeader(e *entry, end int64) bool {
	if e.Position < 0 || e.Size < msgSetHeaderLen+minMessageSize ||
		e.Position+int64(e.Size) > end {
		return false
	}
	header := make([]byte, msgSetHeaderLen)
	if _, err := s.log.ReadAt(header, e.Position); err != nil {
		return false
	}
	ms := messageSet(header)
	if ms.Offset() != e.Offset || int64(ms.Size())+msgSetHeaderLen != int64(e.Size) {
		return false
	}
	e.LeaderEpoch = ms.LeaderEpoch()
	return true
}

// verifyIndexChain checks that the index entries describe consecutive message
// sets from the start of the log with increasing offsets, ending within the
// first end bytes. It catches garbage index entries anywhere in the index.
func (s *segment) verifyIndexChain(end int64) bool {
	var (
		n          = s.Index.CountEntries()
		e          = new(entry)
		pos        = int64(0)
		prevOffset = s.BaseOffset - 1
	)
	for i := int64(0); i < n; i++ {
		if err := s.Index.ReadEntryAtFileOffset(e, i*entryWidth); err != nil {
			return false
		}
		if e.Position != pos || e.Offset <= prevOffset ||
			e.Size < msgSetHeaderLen+minMessageSize {
			return false
		}
		pos += int64(e.Size)
		prevOffset = e.Offset
	}
	return pos <= end
}

// recover makes the segment's log file and index agree after the segment was
// opened. A process that dies between writing a message set to the log and
// writing its index entry leaves a torn tail: complete or partial message sets
// past the end of the index. Without this, the next append would be written
// after them and the segment would hold two entries for the same offset.
//
// Only the segment being written when the process died (the last one) can
// have a torn tail, and only if it wasn't closed cleanly (its index is still
// preallocated; see uncleanIndex). Its valid message sets past the verified end
// of the index are indexed (like Kafka, we keep well-formed data that was
// written; it was never acknowledged as committed, and follower truncation
// reconciles it), and anything after the first invalid one is truncated away.
// If its index can't be trusted, the index is rebuilt from the log.
//
// Any other segment must already be complete. Its index may be rebuilt if it
// doesn't match the log, but if that would require discarding data the
// segment is corrupt (e.g. bit rot, or a lost index on top of damaged data):
// recover returns errSegmentCorrupt rather than discarding data. Note that
// data the index covers is only checked at its last entry here; corruption
// inside it is detected when read (CRC check).
//
// It returns whether any log bytes were truncated.
func (s *segment) recover(last bool, log logger.Logger) (bool, error) {
	s.Lock()
	defer s.Unlock()

	var (
		fileSize   = s.position
		count      = s.Index.CountEntries()
		unclean    = s.uncleanIndex
		anchor     *entry
		indexedEnd int64
		trusted    = true
	)
	if count > 0 {
		anchor = new(entry)
		if err := s.Index.ReadEntryAtFileOffset(anchor, (count-1)*entryWidth); err != nil {
			return false, err
		}
		trusted = s.readEntryHeader(anchor, fileSize)
		if trusted && unclean {
			trusted = s.verifyIndexChain(fileSize)
		}
		if trusted {
			indexedEnd = anchor.Position + int64(anchor.Size)
		}
	}

	var (
		entries     []*entry
		end         int64
		rebuilt     bool
		canTruncate bool
	)
	switch {
	case trusted && indexedEnd == fileSize:
		// Log and index agree. Clear any stale entries past the end of the
		// index, which would break the index's binary search for its end.
		if unclean {
			return false, s.Index.zeroTail()
		}
		return false, nil

	case trusted && count > 0:
		// Data past a verified index: valid message sets must continue it.
		// Only the last segment can have a torn tail, and its index may look
		// cleanly closed: after a reopen or a segment replacement the index is
		// shrunk, and it only grows after the next log write. If the index was
		// rebuilt from the log on open, it says nothing about where writes
		// stopped, so the stricter rule for rebuilt indexes applies.
		canTruncate = last && (!s.indexRebuilt || unclean)
		entries, end = s.scanValid(indexedEnd, fileSize, scanRules{
			anchored:   true,
			prevOffset: anchor.Offset,
			prevEpoch:  anchor.LeaderEpoch,
		}, log)

	default:
		// The index can't be trusted, or has no entries for a non-empty
		// log: rebuild it from the log. Discarding data is only plausible
		// for the last segment of a process that died mid-write, which leaves
		// its index preallocated (it grows before an entry is written). A
		// cleanly closed index that doesn't match its log means corruption.
		canTruncate = last && unclean
		entries, end = s.scanValid(0, fileSize, scanRules{prevOffset: s.BaseOffset - 1}, log)
		rebuilt = true
	}

	if end < fileSize && !canTruncate {
		return false, errors.Wrapf(errSegmentCorrupt,
			"segment %s has invalid data at byte %d of %d and isn't the segment "+
				"being written to (or was closed cleanly)", s.logPath(), end, fileSize)
	}
	if rebuilt {
		if err := s.replaceIndex(entries); err != nil {
			return false, err
		}
	} else {
		if len(entries) > 0 {
			if err := s.Index.writeEntries(entries); err != nil {
				return false, err
			}
			last := entries[len(entries)-1]
			s.lastOffset = last.Offset
			s.lastWriteTime = last.Timestamp
		}
		if err := s.Index.zeroTail(); err != nil {
			return false, err
		}
	}
	if log != nil {
		how := "indexed past the end of the index"
		if rebuilt {
			how = "indexed by rebuilding the index"
		}
		log.Warnf("Recovered segment %s: %d message(s) %s, %d invalid byte(s) truncated",
			s.logPath(), len(entries), how, fileSize-end)
	}
	return s.truncateLog(end, fileSize)
}

// truncateLog truncates the segment's log file to end bytes if it's longer.
// Must be called with the segment lock held.
func (s *segment) truncateLog(end, fileSize int64) (bool, error) {
	if end >= fileSize {
		return false, nil
	}
	if err := s.log.Truncate(end); err != nil {
		return false, errors.Wrap(err, "failed to truncate log file")
	}
	if err := s.log.Sync(); err != nil {
		return false, errors.Wrap(err, "failed to sync log file")
	}
	s.position = end
	return true, nil
}

// replaceIndex replaces the segment's index with a new one holding the given
// entries, and resets the segment's offsets and write times from them. Must
// be called with the segment lock held.
func (s *segment) replaceIndex(entries []*entry) error {
	if err := s.Index.Close(); err != nil {
		return err
	}
	if err := os.Remove(s.indexPath()); err != nil && !os.IsNotExist(err) {
		return errors.Wrap(err, "failed to remove index file")
	}
	idx, err := newIndex(options{path: s.indexPath(), baseOffset: s.BaseOffset})
	if err != nil {
		return err
	}
	// A new index is preallocated; its entries start at the beginning.
	idx.position = 0
	s.Index = idx
	s.firstOffset, s.lastOffset = -1, -1
	s.firstWriteTime, s.lastWriteTime = 0, 0
	if len(entries) == 0 {
		return nil
	}
	if err := idx.writeEntries(entries); err != nil {
		return err
	}
	first, last := entries[0], entries[len(entries)-1]
	s.firstOffset, s.firstWriteTime = first.Offset, first.Timestamp
	s.lastOffset, s.lastWriteTime = last.Offset, last.Timestamp
	return nil
}

// zeroTail clears the index past its last entry and syncs it. Entries there
// are stale (e.g. left by an interrupted write) and would break
// InitializePosition, which assumes entries followed only by zeros.
func (idx *index) zeroTail() error {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.position >= idx.size {
		return nil
	}
	// Find the last non-zero byte first: the tail is normally all zeros, and
	// writing it would allocate the preallocated (sparse) file on disk.
	tail := idx.mmap[idx.position:idx.size]
	lastNonZero := -1
	for i := len(tail) - 1; i >= 0; i-- {
		if tail[i] != 0 {
			lastNonZero = i
			break
		}
	}
	if lastNonZero < 0 {
		return nil
	}
	clear(tail[:lastNonZero+1])
	return idx.mmap.Sync(gommap.MS_SYNC)
}

// readEpochAt reads the leader epoch of the index entry at index i of the
// segment from its log header.
func (s *segment) readEpochAt(i int64) (int64, uint64, error) {
	e := new(entry)
	if err := s.Index.ReadEntryAtFileOffset(e, i*entryWidth); err != nil {
		return 0, 0, err
	}
	header := make([]byte, msgSetHeaderLen)
	if _, err := s.log.ReadAt(header, e.Position); err != nil {
		return 0, 0, err
	}
	return e.Offset, messageSet(header).LeaderEpoch(), nil
}

// repairLeaderEpochs adds leader epochs present in the log but missing from
// the leader epoch cache. That happens when the process dies after writing
// messages of a new epoch but before the cache assigned it (it's updated after
// the write), when recovery indexed a torn tail, or when a version 0
// checkpoint was discarded (then the whole cache is rebuilt). Each newer epoch
// is assigned at the offset after the last message of the epoch before it, as
// append does. Epochs only increase along a log, so instead of reading every
// message header it binary-searches each segment for the messages where the
// epoch changes, from the end of the log down to the cache's latest epoch.
// Must run after the cache was cleared of entries past the log end.
func (l *commitLog) repairLeaderEpochs() error {
	latest := l.leaderEpochCache.LastLeaderEpoch()
	type epochStart struct {
		epoch  uint64
		offset int64
	}
	var (
		starts     []epochStart // Newest first
		laterEpoch uint64       // Epoch of the first message of the segment after the current one
		haveLater  bool
		done       bool
	)
	for si := len(l.segments) - 1; si >= 0 && !done; si-- {
		seg := l.segments[si]
		n := seg.Index.CountEntries()
		if n == 0 {
			continue
		}
		read := func(i int64) (int64, uint64, error) {
			offset, epoch, err := seg.readEpochAt(i)
			if err != nil {
				return 0, 0, errors.Wrapf(err, "failed to read leader epoch in segment %s", seg.logPath())
			}
			return offset, epoch, nil
		}
		lastOffset, lastEpoch, err := read(n - 1)
		if err != nil {
			return err
		}
		if haveLater && laterEpoch != lastEpoch && laterEpoch > latest {
			starts = append(starts, epochStart{laterEpoch, lastOffset + 1})
		}
		if lastEpoch <= latest {
			done = true
			break
		}
		firstOffset, firstEpoch, err := read(0)
		if err != nil {
			return err
		}
		// Find every index i where the epoch differs from the one at i-1.
		var bounds []epochStart // Oldest first
		var search func(lo, hi int64, loOffset int64, loEpoch, hiEpoch uint64) error
		search = func(lo, hi int64, loOffset int64, loEpoch, hiEpoch uint64) error {
			if loEpoch == hiEpoch {
				return nil
			}
			if hi-lo == 1 {
				bounds = append(bounds, epochStart{hiEpoch, loOffset + 1})
				return nil
			}
			mid := lo + (hi-lo)/2
			midOffset, midEpoch, err := read(mid)
			if err != nil {
				return err
			}
			if err := search(lo, mid, loOffset, loEpoch, midEpoch); err != nil {
				return err
			}
			return search(mid, hi, midOffset, midEpoch, hiEpoch)
		}
		if err := search(0, n-1, firstOffset, firstEpoch, lastEpoch); err != nil {
			return err
		}
		for k := len(bounds) - 1; k >= 0; k-- {
			if bounds[k].epoch > latest {
				starts = append(starts, bounds[k])
			}
		}
		if firstEpoch <= latest {
			done = true
			break
		}
		laterEpoch, haveLater = firstEpoch, true
	}
	if !done && haveLater {
		// The log's oldest epoch starts at the log's start.
		starts = append(starts, epochStart{laterEpoch, l.segments[0].BaseOffset})
	}
	if len(starts) == 0 {
		return nil
	}
	for k := len(starts) - 1; k >= 0; k-- {
		if err := l.leaderEpochCache.AssignAfterGap(starts[k].epoch, starts[k].offset); err != nil {
			return err
		}
	}
	l.Logger.Warnf("Recovered leader epochs up to %d missing from the leader epoch "+
		"cache of log %s", starts[0].epoch, l.Name)
	return nil
}
