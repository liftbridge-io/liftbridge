package commitlog

import (
	"time"

	"github.com/liftbridge-io/liftbridge/server/logger"
)

// computeTTL calculates the age cutoff for messages when there is an age
// retention policy. This function exists for mocking purposes.
var computeTTL = func(age time.Duration) int64 {
	return time.Now().Add(-age).UnixNano()
}

// deleteCleanerOptions contains configuration settings for the DeleteCleaner.
type deleteCleanerOptions struct {
	Retention struct {
		Bytes    int64
		Messages int64
		Age      time.Duration
	}
	Logger logger.Logger
	Name   string
}

// deleteCleaner implements the delete cleanup policy which deletes old log
// segments based on the retention policy.
type deleteCleaner struct {
	deleteCleanerOptions
}

// newDeleteCleaner returns a new cleaner which enforces log retention
// policies by deleting segments.
func newDeleteCleaner(opts deleteCleanerOptions) *deleteCleaner {
	return &deleteCleaner{opts}
}

// Clean will enforce the log retention policy by deleting old segments.
// Deletion only occurs at the segment granularity.
func (c *deleteCleaner) Clean(segments []*segment) ([]*segment, error) {
	kept, toDelete := c.plan(segments)
	return kept, c.deleteSegments(toDelete)
}

// plan returns the segments the retention policy keeps and those it deletes
// (always the oldest ones, never the last). It doesn't delete anything.
func (c *deleteCleaner) plan(segments []*segment) ([]*segment, []*segment) {
	if len(segments) == 0 || c.noRetentionLimits() {
		return segments, nil
	}
	var toDelete []*segment

	// Limit by age first.
	if c.Retention.Age > 0 {
		segments = c.applyAgeLimit(segments, &toDelete)
	}

	// Next limit by number of messages.
	if c.Retention.Messages > 0 {
		segments = c.applyMessagesLimit(segments, &toDelete)
	}

	// Lastly limit by number of bytes.
	if c.Retention.Bytes > 0 {
		segments = c.applyBytesLimit(segments, &toDelete)
	}

	return segments, toDelete
}

func (c *deleteCleaner) noRetentionLimits() bool {
	return c.Retention.Bytes == 0 && c.Retention.Messages == 0 && c.Retention.Age == 0
}

func (c *deleteCleaner) applyMessagesLimit(segments []*segment, toDelete *[]*segment) []*segment {
	// We must retain at least the active segment.
	if len(segments) <= 1 {
		return segments
	}

	// We start at the most recent segment and work our way backwards until we
	// meet the retention size.
	totalMessages := segments[len(segments)-1].MessageCount()
	i := len(segments) - 2
	for ; i > -1; i-- {
		totalMessages += segments[i].MessageCount()
		if totalMessages > c.Retention.Messages {
			break
		}
	}
	*toDelete = append(*toDelete, segments[:i+1]...)
	return segments[i+1:]
}

func (c *deleteCleaner) applyBytesLimit(segments []*segment, toDelete *[]*segment) []*segment {
	// We must retain at least the active segment.
	if len(segments) <= 1 {
		return segments
	}

	// We start at the most recent segment and work our way backwards until we
	// meet the retention size.
	totalBytes := segments[len(segments)-1].Position()
	i := len(segments) - 2
	for ; i > -1; i-- {
		totalBytes += segments[i].Position()
		if totalBytes > c.Retention.Bytes {
			break
		}
	}
	*toDelete = append(*toDelete, segments[:i+1]...)
	return segments[i+1:]
}

func (c *deleteCleaner) applyAgeLimit(segments []*segment, toDelete *[]*segment) []*segment {
	// We must retain at least the active segment.
	if len(segments) <= 1 {
		return segments
	}

	// Collect all segments whose last-written timestamp is less than the TTL
	// with the exception of the active (last) segment.
	ttl := computeTTL(c.Retention.Age)
	idx := 0
	for idx < len(segments)-1 && segments[idx].lastWriteTime < ttl {
		idx++
	}
	*toDelete = append(*toDelete, segments[:idx]...)
	return segments[idx:]
}

// markDeleted marks segments being removed from the log so that a reader
// holding one gets ErrSegmentReplaced once it's closed, and looks the log's
// segments up again (they must be out of the list by then).
func markDeleted(segments []*segment) {
	for _, seg := range segments {
		seg.MarkDeleted()
		seg.Lock()
		seg.replaced = true
		seg.Unlock()
	}
}

// deleteSegments marks segments removed from the log deleted (see
// markDeleted) and deletes their files. It keeps going past failures and
// returns the first; files it couldn't delete come back as head segments on
// restart, and retention deletes them again.
func (c *deleteCleaner) deleteSegments(segments []*segment) error {
	markDeleted(segments)
	var firstErr error
	for _, seg := range segments {
		if err := seg.Delete(); err != nil {
			c.Logger.Warnf("Failed to delete segment %d: %v", seg.BaseOffset, err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}
