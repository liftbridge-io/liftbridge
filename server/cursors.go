package server

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	client "github.com/liftbridge-io/liftbridge/client/v3/api"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

const (
	defaultCursorTimeout = 5 * time.Second
	cursorCacheSize      = 512
)

// cursorManager provides an API for managing consumer cursor positions for
// stream partitions. A cursorManager can only accept operations for requests
// that map to internal cursor partitions of which this server is the leader.
// Otherwise, it will return an error.
type cursorManager struct {
	*Server
	mu sync.Mutex // serializes cursor writes, so the cache follows the log's order
	// cacheMu guards cache and gen. It's never held across I/O: becoming a
	// cursor partition leader (on the Raft FSM goroutine) takes it.
	cacheMu      sync.Mutex
	cache        *lru.Cache
	gen          uint64              // bumped when the cache is purged
	unsettled    map[string]struct{} // keys whose last write failed: it may still land, so reads don't cache them
	disableCache bool                // Used for testing purposes only
}

func newCursorManager(s *Server) *cursorManager {
	// Ignoring error here because it's only returned if size is <= 0.
	cache, _ := lru.New(cursorCacheSize)
	return &cursorManager{
		Server:    s,
		cache:     cache,
		unsettled: make(map[string]struct{}),
	}
}

// Initialize cursor management by creating the cursors stream if it doesn't
// yet exist and the configured number of partitions is greater than 0. This
// should be called when this node has been elected metadata leader to ensure
// the cursors stream exists.
func (c *cursorManager) Initialize() error {
	if c.config.CursorsStream.Partitions == 0 {
		return nil
	}
	if stream := c.metadata.GetStream(cursorsStream); stream != nil {
		return nil
	}

	partitions := make([]*proto.Partition, c.config.CursorsStream.Partitions)
	for i := int32(0); i < c.config.CursorsStream.Partitions; i++ {
		partitions[i] = &proto.Partition{
			Subject:           c.storedSubject(cursorsStream),
			Stream:            cursorsStream,
			ReplicationFactor: c.config.CursorsStream.ReplicationFactor,
			Id:                i,
		}
	}
	stream := &proto.Stream{
		Name:       cursorsStream,
		Subject:    c.storedSubject(cursorsStream),
		Partitions: partitions,
		Config: &proto.StreamConfig{
			CompactEnabled:                &proto.NullableBool{Value: true},
			AutoPauseTime:                 &proto.NullableInt64{Value: c.config.CursorsStream.AutoPauseTime.Milliseconds()},
			AutoPauseDisableIfSubscribers: &proto.NullableBool{Value: true},
		},
	}
	status := c.metadata.CreateStream(context.Background(), &proto.CreateStreamOp{Stream: stream})
	if status == nil || status.Code() == codes.AlreadyExists {
		return nil
	}

	return status.Err()
}

// PartitionLeaderChanged should be called when this server becomes the leader
// or a follower of any cursor partition. It clears the cache: a value cached
// in an earlier term may be older than one another leader committed since.
// Bumping gen keeps a read that started before from adding a value back.
func (c *cursorManager) PartitionLeaderChanged() {
	c.cacheMu.Lock()
	c.gen++
	c.cache.Purge()
	c.cacheMu.Unlock()
}

// SetCursor stores a cursor position for a particular stream partition
// uniquely identified by an opaque string. This returns an error if persisting
// the cursor failed.
func (c *cursorManager) SetCursor(ctx context.Context, streamName, cursorID string, partitionID int32, offset int64) *status.Status {
	var (
		cursorKey              = c.getCursorKey(cursorID, streamName, partitionID)
		cursorsPartitionID, st = c.getCursorsPartitionID(cursorKey)
	)
	if st != nil {
		return st
	}

	partition := c.metadata.GetPartition(cursorsStream, cursorsPartitionID)
	if partition == nil {
		return status.Newf(codes.Internal, "Cursors partition %d does not exist", cursorsPartitionID)
	}
	if leader, _ := partition.GetLeader(); leader != c.config.Clustering.ServerID {
		return status.New(codes.FailedPrecondition, "Server not cursor partition leader")
	}

	var (
		cursor = &proto.Cursor{
			Stream:    streamName,
			Partition: partitionID,
			CursorId:  cursorID,
			Offset:    offset,
		}
		serializedCursor, err = cursor.Marshal()
	)
	if err != nil {
		panic(err)
	}

	ctx, cancel := ensureTimeout(ctx, defaultCursorTimeout)
	defer cancel()

	// We lock on write to ensure ordering is consistent between the partition
	// and in-memory cache even though the cache itself is thread-safe.
	c.mu.Lock()
	defer c.mu.Unlock()
	cacheKey := string(cursorKey)
	c.cacheMu.Lock()
	gen := c.gen
	c.cacheMu.Unlock()

	_, err = c.api.publishInternal(ctx, &client.PublishRequest{
		Key:       cursorKey,
		Value:     serializedCursor,
		Stream:    cursorsStream,
		Partition: cursorsPartitionID,
		AckPolicy: client.AckPolicy_ALL,
	})
	if err != nil {
		// The write may still commit: drop the cached value, which would
		// then be older than the log's. Reads don't cache while the write
		// is pending (see GetCursor).
		c.cacheMu.Lock()
		c.cache.Remove(cacheKey)
		c.unsettled[cacheKey] = struct{}{}
		c.cacheMu.Unlock()
		// Pass on the codes that tell a client to retry; anything else
		// describes the internal cursors stream, not the caller's request.
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.Unavailable, codes.FailedPrecondition, codes.DeadlineExceeded:
				return st
			}
		}
		return status.New(codes.Internal, err.Error())
	}

	// Cache the offset. If the cache was purged meanwhile (a leader change:
	// another leader may have written a newer value since), drop the key
	// instead: a read may have cached an older value after the purge.
	c.cacheMu.Lock()
	delete(c.unsettled, cacheKey)
	if c.gen == gen {
		c.cache.Add(cacheKey, cursor.Offset)
	} else {
		c.cache.Remove(cacheKey)
	}
	c.cacheMu.Unlock()

	return nil
}

// GetCursor returns the latest partition offset for the given cursor, if it
// exists.
func (c *cursorManager) GetCursor(ctx context.Context, streamName, cursorID string, partitionID int32) (int64, *status.Status) {
	var (
		cursorKey              = c.getCursorKey(cursorID, streamName, partitionID)
		cursorsPartitionID, st = c.getCursorsPartitionID(cursorKey)
	)
	if st != nil {
		return 0, st
	}

	partition := c.metadata.GetPartition(cursorsStream, cursorsPartitionID)
	if partition == nil {
		return 0, status.Newf(codes.Internal, "Cursors partition %d does not exist", cursorsPartitionID)
	}
	if leader, _ := partition.GetLeader(); leader != c.config.Clustering.ServerID {
		return 0, status.New(codes.FailedPrecondition, "Server not cursor partition leader")
	}

	cacheKey := string(cursorKey)
	c.cacheMu.Lock()
	gen := c.gen
	if !c.disableCache {
		if offset, ok := c.cache.Get(cacheKey); ok {
			c.cacheMu.Unlock()
			return offset.(int64), nil
		}
	}
	c.cacheMu.Unlock()

	ctx, cancel := ensureTimeout(ctx, defaultCursorTimeout)
	defer cancel()
	partition, st = c.waitTermCommitted(ctx, cursorsPartitionID)
	if st != nil {
		return 0, st
	}

	// Find the latest offset for the cursor in the log. The result is cached
	// only if the log was quiet: everything committed before the read, and
	// nothing appended or committed during it. Otherwise a write may be
	// pending (one that failed for its caller may still commit) or have
	// committed meanwhile, and the result could be older than the log's.
	hw := partition.log.HighWatermark()
	quiet := hw == partition.log.NewestOffset()
	offset, err := c.getLatestCursorOffset(ctx, cursorKey, partition)
	if err != nil {
		return 0, status.New(codes.Internal, err.Error())
	}

	// Cache the offset, unless the cache was purged meanwhile (a leader
	// change) or a write cached a newer value. The log is checked again
	// under cacheMu: a write that commits after this check updates the cache
	// after this add (SetCursor caches once its write is committed).
	c.cacheMu.Lock()
	quiet = quiet && partition.log.HighWatermark() == hw && partition.log.NewestOffset() == hw
	_, unsettled := c.unsettled[cacheKey]
	if quiet && !unsettled && c.gen == gen {
		c.cache.ContainsOrAdd(cacheKey, offset)
	}
	c.cacheMu.Unlock()

	return offset, nil
}

// waitTermCommitted waits until this server leads the cursors partition and
// has committed everything it had when it started leading, and returns the
// partition. Before that, its HW can be below cursors committed in an earlier
// term (restored from a checkpoint after a crash, or not yet learned from the
// previous leader), and reading up to it would return an older cursor, or none
// (#532). A paused partition (cursor partitions pause when idle) is resumed.
func (c *cursorManager) waitTermCommitted(ctx context.Context, id int32) (*partition, *status.Status) {
	resumed := false
	for {
		// Resuming replaces the partition object: look it up each time.
		partition := c.metadata.GetPartition(cursorsStream, id)
		if partition == nil {
			return nil, status.Newf(codes.Internal, "Cursors partition %d does not exist", id)
		}
		if leader, _ := partition.GetLeader(); leader != c.config.Clustering.ServerID {
			return nil, status.New(codes.FailedPrecondition, "Server not cursor partition leader")
		}
		if partition.TermCommitted() {
			return partition, nil
		}
		// Resume it, again if it paused again while waiting.
		if partition.IsPaused() {
			if err := c.api.resumeStream(ctx, cursorsStream, id); err != nil {
				// Retryable (e.g. the metadata leader is changing).
				return nil, status.New(codes.Unavailable,
					fmt.Sprintf("Failed to resume cursors partition: %v", err))
			}
			if !resumed {
				// Usually applied here already: check again right away.
				resumed = true
				continue
			}
		}
		select {
		case <-ctx.Done():
			return nil, status.New(codes.Unavailable,
				"Cursor partition leader has not committed its log yet, retry")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (c *cursorManager) getCursorsPartitionID(cursorKey []byte) (int32, *status.Status) {
	stream := c.metadata.GetStream(cursorsStream)
	if stream == nil {
		return 0, status.New(codes.Internal, "Cursors stream does not exist")
	}

	var (
		cursorsPartitionID = int32(hasher(cursorKey) % uint32(len(stream.GetPartitions())))
		cursorsPartition   = stream.GetPartition(cursorsPartitionID)
	)
	if cursorsPartition == nil {
		return 0, status.Newf(codes.Internal, "Cursors partition %d does not exist", cursorsPartitionID)
	}

	leader, _ := cursorsPartition.GetLeader()
	if leader != c.config.Clustering.ServerID {
		// TODO: Attempt to forward to partition leader.
		return 0, status.Newf(codes.FailedPrecondition, "Server not leader for cursors partition %d", cursorsPartitionID)
	}

	return cursorsPartitionID, nil
}

func (c *cursorManager) getCursorKey(cursorID, streamName string, partitionID int32) []byte {
	return []byte(fmt.Sprintf("%s,%s,%d", cursorID, streamName, partitionID))
}

func (c *cursorManager) getLatestCursorOffset(ctx context.Context, cursorKey []byte, partition *partition) (
	int64, error) {

	hw := partition.log.HighWatermark()
	oldest := partition.log.OldestOffset()

	// No cursors have been committed or the cursors partition is now empty so
	// return -1.
	if hw == -1 || oldest == -1 {
		return -1, nil
	}

	// Use reverse subscription to find the latest cursor value efficiently.
	// By reading from newest to oldest, the first matching key is the latest
	// cursor value, allowing early exit instead of scanning all messages.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sub, err := c.api.SubscribeInternal(ctx, &client.SubscribeRequest{
		Stream:        cursorsStream,
		Partition:     partition.Id,
		StartPosition: client.StartPosition_LATEST,
		Resume:        true,
		Reverse:       true,
	})
	if err != nil {
		return 0, err
	}
	defer sub.Close()
	var (
		cursor = new(proto.Cursor)
		msgC   = sub.Messages()
		errC   = sub.Errors()
	)
	for {
		select {
		case msg := <-msgC:
			if bytes.Equal(msg.Key, cursorKey) {
				// When reading in reverse, the first match is the latest value.
				if err := cursor.Unmarshal(msg.Value); err != nil {
					c.logger.Errorf("Invalid cursor message in cursors stream: %v", err)
				} else {
					return cursor.Offset, nil
				}
			}
			// Reached the oldest message without finding the cursor key.
			if msg.Offset == oldest {
				return -1, nil
			}
		case err := <-errC:
			// ResourceExhausted means we've read all messages (reached end of
			// reverse iteration).
			if err.Code() == codes.ResourceExhausted {
				return -1, nil
			}
			return 0, err.Err()
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}
