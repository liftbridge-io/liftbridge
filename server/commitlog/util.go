package commitlog

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"

	"github.com/pkg/errors"
)

// findSegment returns the first segment whose next assignable offset is
// greater than the given offset. Returns nil and the index where the segment
// would be if there is no such segment.
func findSegment(segments []*segment, offset int64) (*segment, int) {
	n := len(segments)
	idx := sort.Search(n, func(i int) bool {
		return segments[i].NextOffset() > offset
	})
	if idx == n {
		return nil, idx
	}
	return segments[idx], idx
}

// findSegmentContains returns the first segment whose next assignable offset
// is greater than the given offset and a bool indicating if the returned
// segment contains the offset, meaning the offset is between the segment's
// base offset and next assignable offset. Note that because the segment could
// be compacted, "contains" does not guarantee the offset is actually present,
// only that it's within the bounds.
func findSegmentContains(segments []*segment, offset int64) (*segment, bool) {
	seg, _ := findSegment(segments, offset)
	if seg == nil {
		return nil, false
	}
	return seg, seg.BaseOffset <= offset
}

// findSegmentIndexByTimestamp returns the index of the first segment whose
// base timestamp is greater than the given timestamp. Returns the index where
// the segment would be if there is no segment whose base timestamp is greater,
// i.e. the length of the slice.
func findSegmentIndexByTimestamp(segments []*segment, timestamp int64) (int, error) {
	var (
		n   = len(segments)
		err error
	)
	idx := sort.Search(n, func(i int) bool {
		// Read the first entry in the segment to determine the base timestamp.
		var entry entry
		if e := segments[i].Index.ReadEntryAtLogOffset(&entry, 0); e != nil {
			err = e
			return true
		}
		return entry.Timestamp > timestamp
	})
	return idx, err
}

// findSegmentByBaseOffset returns the first segment whose base offset is
// greater than or equal to the given offset. Returns nil if there is no such
// segment.
func findSegmentByBaseOffset(segments []*segment, offset int64) *segment {
	n := len(segments)
	idx := sort.Search(n, func(i int) bool {
		return segments[i].BaseOffset >= offset
	})
	if idx == n {
		return nil
	}
	return segments[idx]
}

func roundDown(total, factor int64) int64 {
	return factor * (total / factor)
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// removeSegmentFiles removes the log and index files of a segment with the
// given suffix (e.g. a temporary copy left by an interrupted cleaning or
// truncation), if present.
func removeSegmentFiles(path string, baseOffset int64, suffix string) error {
	for _, name := range []string{
		filepath.Join(path, fmt.Sprintf(fileFormat, baseOffset, logSuffix+suffix)),
		filepath.Join(path, fmt.Sprintf(fileFormat, baseOffset, indexSuffix+suffix)),
	} {
		if err := os.Remove(name); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// syncFile makes the file's data durable. A failure is reported as fatal by
// callers: after a failed fsync the kernel may have dropped the dirty pages,
// so retrying could report success for lost data.
func syncFile(f *os.File) error {
	fsOp("sync", f.Name())
	if err := f.Sync(); err != nil {
		return errors.Wrapf(err, "fsync of %s failed", f.Name())
	}
	return nil
}

// syncDir makes the directory's entries (created, renamed and removed files)
// durable.
func syncDir(path string) error {
	fsOp("dirsync", path)
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return errors.Wrapf(err, "fsync of directory %s failed", path)
	}
	return nil
}

// fsOpHook, if set, is called before each file operation that matters for
// durability: "create", "sync", "dirsync", "rename", "unlink", "checkpoint"
// (tests check their order).
var fsOpHook atomic.Value // func(op, path string)

func fsOp(op, path string) {
	if hook, ok := fsOpHook.Load().(func(op, path string)); ok && hook != nil {
		hook(op, path)
	}
}
