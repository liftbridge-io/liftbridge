package commitlog

// CommitLog is the durable write-ahead log interface used to back each stream.
type CommitLog interface {
	// CheckpointHW writes the current high watermark to disk now, rather than
	// waiting for the periodic checkpoint. It returns ErrCommitLogClosed if the
	// log is closed.
	CheckpointHW() error

	// Delete closes the log and removes all data associated with it from the
	// filesystem.
	Delete() error

	// NewReader creates a new Reader starting at the given offset. If
	// uncommitted is true, the Reader will read uncommitted messages from the
	// log. Otherwise, it will only return committed messages.
	NewReader(offset int64, uncommitted bool) (*Reader, error)

	// NewReverseReader creates a new ReverseReader starting at the given
	// offset and reading backwards. If uncommitted is true, it will read
	// uncommitted messages. Otherwise, it will only return committed messages
	// (starting from HW if startOffset exceeds it).
	NewReverseReader(startOffset int64, uncommitted bool) (*ReverseReader, error)

	// Truncate removes all messages from the log starting at the given offset.
	Truncate(offset int64) error

	// NewestOffset returns the offset of the last message in the log or -1 if
	// empty.
	NewestOffset() int64

	// OldestOffset returns the offset of the first message in the log or -1 if
	// empty.
	OldestOffset() int64

	// EarliestOffsetAfterTimestamp returns the earliest offset whose timestamp
	// is greater than or equal to the given timestamp.
	EarliestOffsetAfterTimestamp(timestamp int64) (int64, error)

	// LatestOffsetBeforeTimestamp returns the latest offset whose timestamp is
	// less than or equal to the given timestamp.
	LatestOffsetBeforeTimestamp(timestamp int64) (int64, error)

	// SetHighWatermark sets the high watermark on the log. All messages up to
	// and including the high watermark are considered committed.
	SetHighWatermark(hw int64)

	// OverrideHighWatermark sets the high watermark on the log using the given
	// value, even if the value is less than the current HW (e.g. to lower it
	// to the log end when a server becomes leader).
	OverrideHighWatermark(hw int64)

	// HighWatermark returns the high watermark for the log.
	HighWatermark() int64

	// NewLeaderEpoch records that the given leader epoch starts at the next
	// offset, if it's newer than the log's latest epoch. A new leader calls it
	// before answering leader epoch offset requests, so its answers about
	// earlier epochs don't change when it writes its first message.
	NewLeaderEpoch(epoch uint64) error

	// LastOffsetForLeaderEpoch returns the largest leader epoch in the log
	// that is at most the given one, and the last offset (inclusive) of that
	// epoch: the offset before the next epoch's start offset, or the log end
	// offset if it's the latest epoch. If no epoch in the log is at most the
	// given one (or the log has no epochs), it returns epoch 0, which is never
	// a real leader epoch, and the offset before the log's first epoch (or the
	// log end offset). An epoch's start offset is the offset after the last
	// message of the epoch before it (where compaction removed messages, a
	// replica may record an earlier start than the leader did, never a later
	// one), or the log's start offset for its oldest epoch.
	LastOffsetForLeaderEpoch(epoch uint64) (uint64, int64)

	// LastLeaderEpoch returns the latest leader epoch for the log.
	LastLeaderEpoch() uint64

	// Append writes the given batch of messages to the log and returns their
	// corresponding offsets in the log. This will return ErrCommitLogReadonly
	// if the log is in readonly mode.
	Append(msg []*Message) ([]int64, error)

	// AppendMessageSet writes the given message set data to the log and
	// returns the corresponding offsets in the log. This can be called even if
	// the log is in readonly mode to allow for reconciliation, e.g. when
	// replicating from another log.
	AppendMessageSet(ms []byte) ([]int64, error)

	// Clean applies retention and compaction rules against the log, if
	// applicable.
	Clean() error

	// NotifyLEO registers and returns a channel which is closed when messages
	// past the given log end offset are added to the log. If the given offset
	// is no longer the log end offset, the channel is closed immediately.
	// Waiter is an opaque value that uniquely identifies the entity waiting
	// for data.
	NotifyLEO(waiter interface{}, leo int64) <-chan struct{}

	// SetReadonly marks the log as readonly. When in readonly mode, new
	// messages cannot be added to the log with Append and committed readers
	// will read up to the log end offset (LEO), if the HW allows so, and then
	// will receive an ErrCommitLogReadonly error. This will unblock committed
	// readers waiting for data if they are at the LEO. Readers will continue
	// to block if the HW is less than the LEO. This does not affect
	// uncommitted readers. Messages can still be written to the log with
	// AppendMessageSet for reconciliation purposes, e.g. when replicating from
	// another log.
	SetReadonly(readonly bool)

	// IsReadonly indicates if the log is in readonly mode.
	IsReadonly() bool

	// IsConcurrencyControlEnabled indicates if the log should check for concurrency before appending messages
	IsConcurrencyControlEnabled() bool

	// Close closes each log segment file and stops the background goroutine
	// checkpointing the high watermark to disk.
	Close() error
}
