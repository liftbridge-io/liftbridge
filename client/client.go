// Package liftbridge implements a client for Liftbridge, an open source
// streaming and pipeline engine: durable, replicated, partitioned message
// streams with a publish-subscribe log API that is highly available and
// horizontally scalable.
//
// This package provides APIs for creating, publishing to and consuming
// Liftbridge streams, and for consumer groups and cursors.
package liftbridge

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	proto "github.com/liftbridge-io/liftbridge/client/v3/api"
)

// MaxReplicationFactor can be used to tell the server to set the replication
// factor equal to the current number of servers in the cluster when creating a
// stream.
const MaxReplicationFactor int32 = -1

// StartPosition controls where to begin consuming in a stream.
type StartPosition int32

func (s StartPosition) toProto() proto.StartPosition {
	return proto.StartPosition(s)
}

// StopPosition controls where to stop consuming in a stream.
type StopPosition int32

func (s StopPosition) toProto() proto.StopPosition {
	return proto.StopPosition(s)
}

const (
	defaultMaxConnsPerBroker   = 2
	defaultKeepAliveTime       = 30 * time.Second
	defaultResubscribeWaitTime = 30 * time.Second
	defaultAckWaitTime         = 5 * time.Second
	defaultKeepaliveInterval   = 10 * time.Second
	defaultMetadataRefresh     = 30 * time.Second
	defaultConnectTimeout      = 10 * time.Second
	keepaliveTimeout           = 5 * time.Second
	refreshDebounce            = time.Second
	refreshTimeout             = 10 * time.Second

	cursorsStream = "__cursors"
)

var (
	// ErrStreamExists is returned by CreateStream if the specified stream
	// already exists in the Liftbridge cluster.
	ErrStreamExists = errors.New("stream already exists")

	// ErrNoSuchStream is returned by DeleteStream if the specified stream does
	// not exist in the Liftbridge cluster.
	ErrNoSuchStream = errors.New("stream does not exist")

	// ErrNoSuchPartition is returned by Subscribe or Publish if the specified
	// stream partition does not exist in the Liftbridge cluster.
	ErrNoSuchPartition = errors.New("stream partition does not exist")

	// ErrStreamDeleted is sent to subscribers when the stream they are
	// subscribed to has been deleted.
	ErrStreamDeleted = errors.New("stream has been deleted")

	// ErrPartitionPaused is sent to subscribers when the stream partition they
	// are subscribed to has been paused.
	ErrPartitionPaused = errors.New("stream partition has been paused")

	// ErrAckTimeout indicates a publish ack was not received in time.
	ErrAckTimeout = errors.New("publish ack timeout")

	// ErrReadonlyPartition is returned when all messages have been read from a
	// read only stream, or when the subscribed to stop position has been
	// reached. It is also returned when attempting to publish to a readonly
	// partition.
	ErrReadonlyPartition = errors.New("readonly partition")

	// ErrClientClosed is returned when publishing with a closed client.
	ErrClientClosed = errors.New("client is closed")

	// ErrNoBrokers is returned when no broker could be reached before the
	// context ended.
	ErrNoBrokers = errors.New("no broker available")

	// ErrBrokerUnavailable is given to a publish's ack handler when the
	// broker it was sent through went down before its ack arrived. The
	// publish may or may not have been committed: like ErrAckTimeout (which
	// it matches with errors.Is), retrying can produce a duplicate.
	ErrBrokerUnavailable error = brokerUnavailableError{}
)

type brokerUnavailableError struct{}

func (brokerUnavailableError) Error() string {
	return "broker unavailable before the publish was acked (outcome unknown)"
}

// Is makes errors.Is(ErrBrokerUnavailable, ErrAckTimeout) true: both mean the
// publish's outcome is unknown.
func (brokerUnavailableError) Is(target error) bool {
	return target == ErrAckTimeout
}

// Handler is the callback invoked by Subscribe when a message is received on
// the specified stream. If err is not nil, the subscription will be terminated
// and no more messages will be received.
type Handler func(msg *Message, err error)

// AckHandler is used to handle the results of asynchronous publishes to a
// stream. If the AckPolicy on the published message is not NONE, the handler
// will receive the ack once it's received from the cluster or an error if the
// message was not received successfully.
//
// Handlers run on the goroutine that receives acks from the broker: they must
// not block, nor publish and wait (publish from another goroutine instead).
type AckHandler func(ack *Ack, err error)

// ackContext tracks state for an in-flight message expecting an ack.
type ackContext struct {
	handler AckHandler
	timer   *time.Timer
	broker  *broker // the broker and stream generation the publish was sent on
	gen     uint64
}

// StreamOptions are used to configure new streams.
type StreamOptions struct {
	// ReplicationFactor controls the number of servers to replicate a stream
	// to. E.g. a value of 1 would mean only 1 server would have the data, and
	// a value of 3 would be 3 servers would have it. If this is not set, it
	// defaults to 1. A value of -1 will signal to the server to set the
	// replication factor equal to the current number of servers in the
	// cluster.
	ReplicationFactor int32

	// Partitions determines how many partitions to create for a stream. If 0,
	// this will behave as a stream with a single partition. If this is not
	// set, it defaults to 1.
	Partitions int32

	// The maximum size a stream's log can grow to, in bytes, before we will
	// discard old log segments to free up space. A value of 0 indicates no
	// limit. If this is not set, it uses the server default value.
	RetentionMaxBytes *int64

	// The maximum size a stream's log can grow to, in number of messages,
	// before we will discard old log segments to free up space. A value of 0
	// indicates no limit. If this is not set, it uses the server default
	// value.
	RetentionMaxMessages *int64

	// The TTL for stream log segment files, after which they are deleted. A
	// value of 0 indicates no TTL. If this is not set, it uses the server
	// default value.
	RetentionMaxAge *time.Duration

	// The frequency to check if a new stream log segment file should be rolled
	// and whether any segments are eligible for deletion based on the
	// retention policy or compaction if enabled. If this is not set, it uses
	// the server default value.
	CleanerInterval *time.Duration

	// The maximum size of a single stream log segment file in bytes. Retention
	// is always done a file at a time, so a larger segment size means fewer
	// files but less granular control over retention. If this is not set, it
	// uses the server default value.
	SegmentMaxBytes *int64

	// The maximum time before a new stream log segment is rolled out. A value
	// of 0 means new segments will only be rolled when segment.max.bytes is
	// reached. Retention is always done a file at a time, so a larger value
	// means fewer files but less granular control over retention. If this is
	// not set, it uses the server default value.
	SegmentMaxAge *time.Duration

	// The maximum number of concurrent goroutines to use for compaction on a
	// stream log (only applicable if compact.enabled is true). If this is not
	// set, it uses the server default value.
	CompactMaxGoroutines *int32

	// CompactEnabled controls the activation of stream log compaction. If this
	// is not set, it uses the server default value.
	CompactEnabled *bool

	// The amount of time a stream partition can go idle before it is
	// automatically paused. If this is not set, it uses the server default
	// value.
	AutoPauseTime *time.Duration

	// Disables automatic partition pausing when there are subscribers. If this
	// is not set, it uses the server default value.
	AutoPauseDisableIfSubscribers *bool

	// The minimum number of replicas that must acknowledge a stream write
	// before it can be committed. If this is not set, it uses the server
	// default value.
	MinISR *int

	// OptimisticConcurrencyControl controls the activation of optimistic concurrency control
	// of the stream
	OptimisticConcurrencyControl *bool

	// Encryption controls the activation of encryption data-at-rest on server side
	Encryption *bool
}

func (s *StreamOptions) newRequest(name string) *proto.CreateStreamRequest {
	req := &proto.CreateStreamRequest{
		Name: name,
	}
	req.ReplicationFactor = s.ReplicationFactor
	req.Partitions = s.Partitions
	if s.RetentionMaxAge != nil {
		req.RetentionMaxAge = &proto.NullableInt64{Value: s.RetentionMaxAge.Milliseconds()}
	}
	if s.RetentionMaxBytes != nil {
		req.RetentionMaxBytes = &proto.NullableInt64{Value: *s.RetentionMaxBytes}
	}
	if s.RetentionMaxMessages != nil {
		req.RetentionMaxMessages = &proto.NullableInt64{Value: *s.RetentionMaxMessages}
	}
	if s.CleanerInterval != nil {
		req.CleanerInterval = &proto.NullableInt64{Value: s.CleanerInterval.Milliseconds()}
	}
	if s.SegmentMaxBytes != nil {
		req.SegmentMaxBytes = &proto.NullableInt64{Value: *s.SegmentMaxBytes}
	}
	if s.SegmentMaxAge != nil {
		req.SegmentMaxAge = &proto.NullableInt64{Value: s.SegmentMaxAge.Milliseconds()}
	}
	if s.CompactMaxGoroutines != nil {
		req.CompactMaxGoroutines = &proto.NullableInt32{Value: *s.CompactMaxGoroutines}
	}
	if s.CompactEnabled != nil {
		req.CompactEnabled = &proto.NullableBool{Value: *s.CompactEnabled}
	}
	if s.AutoPauseTime != nil {
		req.AutoPauseTime = &proto.NullableInt64{Value: s.AutoPauseTime.Milliseconds()}
	}
	if s.AutoPauseDisableIfSubscribers != nil {
		req.AutoPauseDisableIfSubscribers = &proto.NullableBool{Value: *s.AutoPauseDisableIfSubscribers}
	}
	if s.MinISR != nil {
		req.MinIsr = &proto.NullableInt32{Value: int32(*s.MinISR)}
	}
	if s.OptimisticConcurrencyControl != nil {
		req.OptimisticConcurrencyControl = &proto.NullableBool{Value: *s.OptimisticConcurrencyControl}
	}
	if s.Encryption != nil {
		req.Encryption = &proto.NullableBool{Value: *s.Encryption}
	}
	return req
}

// StreamOption is a function on the StreamOptions for a stream. These are used
// to configure particular stream options.
type StreamOption func(*StreamOptions) error

// ReplicationFactor is a StreamOption to set the replication factor for a
// stream. The replication factor controls the number of servers to replicate a
// stream to. E.g. a value of 1 would mean only 1 server would have the data,
// and a value of 3 would be 3 servers would have it. If this is not set, it
// defaults to 1. A value of -1 will signal to the server to set the
// replication factor equal to the current number of servers in the cluster.
func ReplicationFactor(replicationFactor int32) StreamOption {
	return func(o *StreamOptions) error {
		o.ReplicationFactor = replicationFactor
		return nil
	}
}

// MaxReplication is a StreamOption to set the stream replication factor equal
// to the current number of servers in the cluster.
func MaxReplication() StreamOption {
	return func(o *StreamOptions) error {
		o.ReplicationFactor = MaxReplicationFactor
		return nil
	}
}

// Partitions is a StreamOption to set the number of partitions for a stream.
// Partitions are ordered, replicated, and durably stored on disk and serve as
// the unit of storage and parallelism for a stream. If this is not set, it
// defaults to 1.
func Partitions(partitions int32) StreamOption {
	return func(o *StreamOptions) error {
		if partitions < 0 {
			return fmt.Errorf("invalid number of partitions: %d", partitions)
		}
		o.Partitions = partitions
		return nil
	}
}

// RetentionMaxBytes sets the value of the retention.max.bytes configuration
// for the stream. This controls the maximum size a stream's log can grow to,
// in bytes, before we will discard old log segments to free up space. A value
// of 0 indicates no limit. If this is not set, it uses the server default
// value.
func RetentionMaxBytes(val int64) StreamOption {
	return func(o *StreamOptions) error {
		o.RetentionMaxBytes = &val
		return nil
	}
}

// RetentionMaxMessages sets the value of the retention.max.messages
// configuration for the stream. This controls the maximum size a stream's log
// can grow to, in number of messages, before we will discard old log segments
// to free up space. A value of 0 indicates no limit. If this is not set, it
// uses the server default value.
func RetentionMaxMessages(val int64) StreamOption {
	return func(o *StreamOptions) error {
		o.RetentionMaxMessages = &val
		return nil
	}
}

// RetentionMaxAge sets the value of the retention.max.age configuration for
// the stream. This controls the TTL for stream log segment files, after which
// they are deleted. A value of 0 indicates no TTL. If this is not set, it uses
// the server default value.
func RetentionMaxAge(val time.Duration) StreamOption {
	return func(o *StreamOptions) error {
		o.RetentionMaxAge = &val
		return nil
	}
}

// CleanerInterval sets the value of the cleaner.interval configuration for the
// stream. This controls the frequency to check if a new stream log segment
// file should be rolled and whether any segments are eligible for deletion
// based on the retention policy or compaction if enabled. If this is not set,
// it uses the server default value.
func CleanerInterval(val time.Duration) StreamOption {
	return func(o *StreamOptions) error {
		o.CleanerInterval = &val
		return nil
	}
}

// SegmentMaxBytes sets the value of the segment.max.bytes configuration for
// the stream. This controls the maximum size of a single stream log segment
// file in bytes. Retention is always done a file at a time, so a larger
// segment size means fewer files but less granular control over retention. If
// this is not set, it uses the server default value.
func SegmentMaxBytes(val int64) StreamOption {
	return func(o *StreamOptions) error {
		o.SegmentMaxBytes = &val
		return nil
	}
}

// SegmentMaxAge sets the value of the segment.max.age configuration for the
// stream. Thia controls the maximum time before a new stream log segment is
// rolled out. A value of 0 means new segments will only be rolled when
// segment.max.bytes is reached. Retention is always done a file at a time, so
// a larger value means fewer files but less granular control over retention.
// If this is not set, it uses the server default value.
func SegmentMaxAge(val time.Duration) StreamOption {
	return func(o *StreamOptions) error {
		o.SegmentMaxAge = &val
		return nil
	}
}

// CompactMaxGoroutines sets the value of the compact.max.goroutines
// configuration for the stream. This controls the maximum number of concurrent
// goroutines to use for compaction on a stream log (only applicable if
// compact.enabled is true). If this is not set, it uses the server default
// value.
func CompactMaxGoroutines(val int32) StreamOption {
	return func(o *StreamOptions) error {
		o.CompactMaxGoroutines = &val
		return nil
	}
}

// CompactEnabled sets the value of the compact.enabled configuration for the
// stream. This controls the activation of stream log compaction. If this is
// not set, it uses the server default value.
func CompactEnabled(val bool) StreamOption {
	return func(o *StreamOptions) error {
		o.CompactEnabled = &val
		return nil
	}
}

// AutoPauseTime sets the value of auto.pause.time. This controls the amount of
// time a stream partition can go idle, i.e. not receive a message, before it
// is automatically paused. If this is not set, it uses the server default
// value.
func AutoPauseTime(val time.Duration) StreamOption {
	return func(o *StreamOptions) error {
		o.AutoPauseTime = &val
		return nil
	}
}

// AutoPauseDisableIfSubscribers sets the value of
// auto.pause.disable.if.subscribers. This controls whether automatic partition
// pausing should be disabled when there are subscribers. If this is not set,
// it uses the server default value.
func AutoPauseDisableIfSubscribers(val bool) StreamOption {
	return func(o *StreamOptions) error {
		o.AutoPauseDisableIfSubscribers = &val
		return nil
	}
}

// MinISR overrides clustering.min.insync.replicas for the given stream. This
// controls the minimum number of replicas that must acknowledge a stream write
// before it can be committed. If this is not set, it uses the server default
// value.
func MinISR(minISR int) StreamOption {
	return func(o *StreamOptions) error {
		o.MinISR = &minISR
		return nil
	}
}

// OptimisticConcurrencyControl sets the value of OptimisticConcurrencyControl, which
// effectively enables the behavior to control concurrency message publish
func OptimisticConcurrencyControl(val bool) StreamOption {
	return func(o *StreamOptions) error {
		o.OptimisticConcurrencyControl = &val
		return nil
	}
}

// Encryption sets the value of Encryption, which enables
// encryption of data at rest on the server side for the given partition
func Encryption(val bool) StreamOption {
	return func(o *StreamOptions) error {
		o.Encryption = &val
		return nil
	}
}

// MetadataOptions are used to control FetchMetadata behavior.
type MetadataOptions struct {
	// ConsumerGroups determines the consumer groups to fetch metadata for. If
	// not set, no consumer group metadata will be fetched.
	ConsumerGroups []string

	// Streams determines the streams to fetch metadata for. If not set,
	// metadata for all streams will be fetched.
	Streams []string

	// replaceCache determines if the metadata cache should be replaced with
	// the fetched metadata.
	replaceCache bool
}

// MetadataOption is a function on the MetadataOptions for FetchMetadata. These
// are used to configure FetchMetadata requests.
type MetadataOption func(*MetadataOptions) error

// ConsumerGroups is a MetadataOption which sets the IDs of the consumer groups
// to fetch metadata for. If this is not set, no consumer group metadata will
// be fetched.
func ConsumerGroups(groupIDs []string) MetadataOption {
	return func(o *MetadataOptions) error {
		o.ConsumerGroups = groupIDs
		return nil
	}
}

// Streams is a MetadataOption which sets the names of the streams to fetch
// metadata for. If this is not set, metadata will be fetched for all streams.
func Streams(names []string) MetadataOption {
	return func(o *MetadataOptions) error {
		o.Streams = names
		return nil
	}
}

// replaceCache determines if the metadata cache should be replaced with the
// fetched metadata.
func replaceCache() MetadataOption {
	return func(o *MetadataOptions) error {
		o.replaceCache = true
		return nil
	}
}

// Client is the main API used to communicate with a Liftbridge cluster. Call
// Connect to get a Client instance.
type Client interface {
	// Close the client connection.
	Close() error

	// CreateStream creates a new stream. Name is the stream identifier, unique
	// in the cluster. It returns ErrStreamExists if a stream with the given
	// name already exists.
	CreateStream(ctx context.Context, name string, opts ...StreamOption) error

	// DeleteStream deletes a stream and all of its partitions. Name is the
	// stream identifier, globally unique.
	DeleteStream(ctx context.Context, name string) error

	// PauseStream pauses a stream and some or all of its partitions. Name is
	// the stream identifier, globally unique. It returns an ErrNoSuchPartition
	// if the given stream or partition does not exist. By default, this will
	// pause all partitions. A partition is resumed when it is published to via
	// the Liftbridge Publish API or ResumeAll is enabled and another partition
	// in the stream is published to.
	PauseStream(ctx context.Context, name string, opts ...PauseOption) error

	// SetStreamReadonly sets the readonly flag on a stream and some or all of
	// its partitions. Name is the stream identifier, globally unique. It
	// returns an ErrNoSuchPartition if the given stream or partition does not
	// exist. By default, this will set the readonly flag on all partitions.
	// Subscribers to a readonly partition will see their subscription ended
	// with a ErrReadonlyPartition error once all messages currently in the
	// partition have been read.
	SetStreamReadonly(ctx context.Context, name string, opts ...ReadonlyOption) error

	// Subscribe creates an ephemeral subscription for the given stream. It
	// begins receiving messages starting at the configured position and waits
	// for new messages when it reaches the end of the stream. The default
	// start position is the end of the stream.
	// ErrNoSuchPartition is returned if the given stream or partition does not
	// exist.
	// ErrReadonlyPartition is return to subscribers when all messages have been
	// read from a read only stream, or when the configured stop position is
	// reached.
	// Use a cancelable Context to close a subscription.
	Subscribe(ctx context.Context, stream string, handler Handler, opts ...SubscriptionOption) error

	// Publish publishes a new message to the Liftbridge stream. The partition
	// that gets published to is determined by the provided partition or
	// Partitioner passed through MessageOptions, if any. If a partition or
	// Partitioner is not provided, this defaults to the base partition.
	//
	// If the AckPolicy is not NONE, this will synchronously block until the
	// ack is received. If the ack is not received in time, ErrAckTimeout is
	// returned. If AckPolicy is NONE, this returns nil on success.
	Publish(ctx context.Context, stream string, value []byte, opts ...MessageOption) (*Ack, error)

	// PublishAsync publishes a new message to the Liftbridge stream and
	// asynchronously processes the ack or error for the message.
	PublishAsync(ctx context.Context, stream string, value []byte, ackHandler AckHandler, opts ...MessageOption) error

	// FetchMetadata returns cluster metadata including broker and stream
	// information.
	FetchMetadata(ctx context.Context, opts ...MetadataOption) (*Metadata, error)

	// SetCursor persists a cursor position for a particular stream partition.
	// This can be used to checkpoint a consumer's position in a stream to
	// resume processing later.
	SetCursor(ctx context.Context, id, stream string, partition int32, offset int64) error

	// FetchCursor retrieves a cursor position for a particular stream
	// partition. It returns -1 if the cursor does not exist.
	FetchCursor(ctx context.Context, id, stream string, partition int32) (int64, error)

	// FetchPartitionMetadata retrieves the metadata of a particular partition
	FetchPartitionMetadata(ctx context.Context, stream string, partition int32) (*PartitionInfo, error)

	// CreateConsumer creates a consumer that is part of a consumer group which
	// consumes a set of streams. Liftbridge handles assigning partitions to
	// the group members and tracking the group's position in the streams.
	CreateConsumer(groupID string, opts ...ConsumerOption) (*Consumer, error)
}

// client implements the Client interface. It maintains a pool of connections
// for each broker in the cluster, limiting the number of connections and
// closing them when they go unused for a prolonged period of time.
type client struct {
	mu          sync.RWMutex
	brokers     *brokers
	ackContexts map[string]*ackContext
	metadata    *metadataCache
	opts        ClientOptions
	dialOpts    []grpc.DialOption
	closed      chan struct{}
	refresh     chan struct{} // asks the refresher for a metadata refresh
	refreshMu   sync.Mutex    // serializes metadata refreshes (applied in order)
}

// Configuration to let the client knows which server it should connect to

type SelectionCriteria int

const (
	Random SelectionCriteria = iota
	Latency
	Workload
)

// ClientOptions are used to control the Client configuration.
type ClientOptions struct {
	// Brokers it the set of hosts the client will use when attempting to
	// connect.
	Brokers []string

	// Deprecated: MaxConnsPerBroker is no longer used since the client now
	// maintains one connection per broker.
	MaxConnsPerBroker int

	// Deprecated: KeepAliveTime is no longer used since the client now
	// maintains one connection per broker.
	KeepAliveTime time.Duration

	// TLSCert is the TLS certificate file to use. The client does not use a
	// TLS connection if this is not set.
	TLSCert string

	// TLSConfig is the TLS configuration to use. The client does not use a
	// TLS connection if this is not set. Overrides TLSCert if set.
	TLSConfig *tls.Config

	// ResubscribeWaitTime is the amount of time to attempt to re-establish a
	// stream subscription after being disconnected. For example, if the server
	// serving a subscription dies and the stream is replicated, the client
	// will attempt to re-establish the subscription once the stream leader has
	// failed over. This failover can take several moments, so this option
	// gives the client time to retry. The default is 30 seconds.
	ResubscribeWaitTime time.Duration

	// AckWaitTime is the default amount of time to wait for an ack to be
	// received for a published message before ErrAckTimeout is returned. This
	// can be overridden on individual requests by setting a timeout on the
	// Context. This defaults to 5 seconds if not set.
	AckWaitTime time.Duration

	// ReadBufferSize configures the size of the read buffer for connections.
	// -1 will use the GRPC defaults. See
	// https://godoc.org/google.golang.org/grpc#WithReadBufferSize.
	ReadBufferSize int

	// WriteBufferSize configures the size of the write buffer for connections.
	// -1 will use the GRPC defaults. See
	// https://godoc.org/google.golang.org/grpc#WithWriteBufferSize.
	WriteBufferSize int

	// Select the server to connecto to based on specific criteria
	ServerSelection SelectionCriteria

	// KeepaliveInterval is how often the client pings a connection with no
	// activity, to detect a broker that stopped answering (a frozen process,
	// a network partition): it's dropped if a ping isn't answered within 5
	// seconds. 0 disables it. Defaults to 10 seconds, the minimum gRPC allows
	// (smaller values are raised to 10 seconds); servers accept pings every 5
	// seconds or more.
	KeepaliveInterval time.Duration

	// MetadataRefreshInterval is how often the client refreshes its list of
	// brokers on its own, which is how a broker that left the list (it was
	// down) is used again once it's back. 0 disables it. It also refreshes,
	// at most once a second, when a known broker goes down or comes back.
	// Defaults to 30 seconds.
	MetadataRefreshInterval time.Duration
}

// ConnectCtx will attempt to connect to a Liftbridge server with multiple
// options.
func (o ClientOptions) ConnectCtx(ctx context.Context) (Client, error) {
	if len(o.Brokers) == 0 {
		return nil, errors.New("no addresses provided")
	}

	opts := []grpc.DialOption{}
	if o.TLSConfig != nil {
		// Setup TLS configuration if it is provided.
		creds := credentials.NewTLS(o.TLSConfig)
		opts = append(opts, grpc.WithTransportCredentials(creds))
	} else if o.TLSCert != "" {
		// Setup TLS credentials if cert is provided.
		creds, err := credentials.NewClientTLSFromFile(o.TLSCert, "")
		if err != nil {
			return nil, fmt.Errorf("could not load tls cert: %s", err)
		}
		opts = append(opts, grpc.WithTransportCredentials(creds))
	} else {
		// Otherwise use an insecure connection.
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	if o.WriteBufferSize >= 0 {
		opts = append(opts, grpc.WithWriteBufferSize(o.WriteBufferSize))
	}
	if o.ReadBufferSize >= 0 {
		opts = append(opts, grpc.WithReadBufferSize(o.ReadBufferSize))
	}
	// gRPC reconnects each broker's connection on its own.
	opts = append(opts, grpc.WithConnectParams(grpc.ConnectParams{
		Backoff: backoff.Config{
			BaseDelay:  100 * time.Millisecond,
			Multiplier: 1.6,
			Jitter:     0.2,
			MaxDelay:   5 * time.Second,
		},
		MinConnectTimeout: 5 * time.Second,
	}))
	if o.KeepaliveInterval > 0 {
		opts = append(opts, grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                o.KeepaliveInterval,
			Timeout:             keepaliveTimeout,
			PermitWithoutStream: true,
		}))
	}

	c := &client{
		opts:        o,
		dialOpts:    opts,
		ackContexts: make(map[string]*ackContext),
		closed:      make(chan struct{}),
		refresh:     make(chan struct{}, 1),
	}
	c.brokers = newBrokers(opts, o.Brokers, c.ackReceived, c.streamFailed, c.requestRefresh)
	c.brokers.probeLatency = o.ServerSelection == Latency
	c.metadata = newMetadataCache(o.Brokers, c.doResilientRPC)

	// Connections are made in the background and outlive ctx: it only bounds
	// the wait for the first broker and the first metadata.
	if err := c.brokers.Update(nil); err != nil {
		c.Close()
		return nil, err
	}
	waitCtx := ctx
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, defaultConnectTimeout)
		defer cancel()
	}
	if err := c.brokers.waitUp(waitCtx); err != nil {
		if ctx.Err() != nil {
			c.Close()
			return nil, ctx.Err()
		}
		connErr := c.brokers.connectError()
		c.Close()
		if connErr != nil {
			return nil, connErr
		}
		return nil, err
	}
	if _, err := c.updateMetadata(ctx); err != nil {
		c.Close()
		return nil, err
	}
	if c.brokers.probeLatency {
		c.brokers.waitMeasured(waitCtx)
	}

	go c.refreshLoop()
	return c, nil
}

// Connect will attempt to connect to a Liftbridge server with multiple
// options.
func (o ClientOptions) Connect() (Client, error) {
	return o.ConnectCtx(context.Background())
}

// DefaultClientOptions returns the default configuration options for the
// client.
func DefaultClientOptions() ClientOptions {
	return ClientOptions{
		MaxConnsPerBroker:       defaultMaxConnsPerBroker,
		KeepAliveTime:           defaultKeepAliveTime,
		ResubscribeWaitTime:     defaultResubscribeWaitTime,
		AckWaitTime:             defaultAckWaitTime,
		ReadBufferSize:          -1,
		WriteBufferSize:         -1,
		KeepaliveInterval:       defaultKeepaliveInterval,
		MetadataRefreshInterval: defaultMetadataRefresh,
	}
}

// KeepaliveInterval is a ClientOption to set how often idle connections are
// pinged to detect a broker that stopped answering (0 disables it). See
// ClientOptions.KeepaliveInterval.
func KeepaliveInterval(interval time.Duration) ClientOption {
	return func(o *ClientOptions) error {
		o.KeepaliveInterval = interval
		return nil
	}
}

// MetadataRefreshInterval is a ClientOption to set how often the client
// refreshes its cluster metadata on its own (0 disables it). See
// ClientOptions.MetadataRefreshInterval.
func MetadataRefreshInterval(interval time.Duration) ClientOption {
	return func(o *ClientOptions) error {
		o.MetadataRefreshInterval = interval
		return nil
	}
}

// ClientOption is a function on the ClientOptions for a connection. These are
// used to configure particular client options.
type ClientOption func(*ClientOptions) error

// MaxConnsPerBroker is a ClientOption to set the maximum number of connections
// to pool for a given broker in the cluster. The default is 2.
//
// Deprecated: the client now maintains one connection per broker.
func MaxConnsPerBroker(max int) ClientOption {
	return func(o *ClientOptions) error {
		o.MaxConnsPerBroker = max
		return nil
	}
}

// KeepAliveTime is a ClientOption to set the amount of time a pooled
// connection can be idle before it is closed and removed from the pool. The
// default is 30 seconds.
//
// Deprecated: the client now maintains one connection per broker.
func KeepAliveTime(keepAlive time.Duration) ClientOption {
	return func(o *ClientOptions) error {
		o.KeepAliveTime = keepAlive
		return nil
	}
}

// TLSCert is a ClientOption to set the TLS certificate for the client.
func TLSCert(cert string) ClientOption {
	return func(o *ClientOptions) error {
		o.TLSCert = cert
		return nil
	}
}

// TLSConfig is a ClientOption to set the TLS configuration for the client.
// Overrides TLSCert.
func TLSConfig(config *tls.Config) ClientOption {
	return func(o *ClientOptions) error {
		o.TLSConfig = config
		return nil
	}
}

// ResubscribeWaitTime is a ClientOption to set the amount of time to attempt
// to re-establish a stream subscription after being disconnected. For example,
// if the server serving a subscription dies and the stream is replicated, the
// client will attempt to re-establish the subscription once the stream leader
// has failed over. This failover can take several moments, so this option
// gives the client time to retry. The default is 30 seconds.
func ResubscribeWaitTime(wait time.Duration) ClientOption {
	return func(o *ClientOptions) error {
		o.ResubscribeWaitTime = wait
		return nil
	}
}

// AckWaitTime is a ClientOption to set the default amount of time to wait for
// an ack to be received for a published message before ErrAckTimeout is
// returned. This can be overridden on individual requests by setting a timeout
// on the Context. This defaults to 5 seconds if not set.
func AckWaitTime(wait time.Duration) ClientOption {
	return func(o *ClientOptions) error {
		o.AckWaitTime = wait
		return nil
	}
}

// ReadBufferSize is a ClientOption to set the read buffer size configuration
// for the client.
func ReadBufferSize(readBufferSize int) ClientOption {
	return func(o *ClientOptions) error {
		o.ReadBufferSize = readBufferSize
		return nil
	}
}

// WriteBufferSize is a ClientOption to set the write buffer size configuration
// for the client.
func WriteBufferSize(writeBufferSize int) ClientOption {
	return func(o *ClientOptions) error {
		o.WriteBufferSize = writeBufferSize
		return nil
	}
}

// SetConnectToLowLatencyServer is a ClientOption to set the client to connect
// to server with lowest latency.
func SetConnectToLowLatencyServer() ClientOption {
	return func(o *ClientOptions) error {
		o.ServerSelection = Latency
		return nil
	}
}

// SetConnectToLowWorkloadServer is a ClientOption to set the client to connect
// to server with lowest work loqd.
func SetConnectToLowWorkloadServer() ClientOption {
	return func(o *ClientOptions) error {
		o.ServerSelection = Workload
		return nil
	}
}

// ConnectCtx creates a Client connection for the given Liftbridge cluster.
// Multiple addresses can be provided. ConnectCtx will use whichever it connects
// successfully to first in random order. The Client will use the pool of
// addresses for failover purposes. Note that only one seed address needs to be
// provided as the Client will discover the other brokers when fetching
// metadata for the cluster. The connection will be blocking if a deadline has
// been provided via the context.
func ConnectCtx(ctx context.Context, addrs []string, options ...ClientOption) (Client, error) {
	opts := DefaultClientOptions()
	opts.Brokers = addrs
	for _, opt := range options {
		if err := opt(&opts); err != nil {
			return nil, err
		}
	}
	return opts.ConnectCtx(ctx)
}

// Connect creates a Client connection for the given Liftbridge cluster.
// Multiple addresses can be provided. Connect will use whichever it connects
// successfully to first in random order. The Client will use the pool of
// addresses for failover purposes. Note that only one seed address needs to be
// provided as the Client will discover the other brokers when fetching
// metadata for the cluster.
func Connect(addrs []string, options ...ClientOption) (Client, error) {
	return ConnectCtx(context.Background(), addrs, options...)
}

// Close the client connection.
func (c *client) Close() error {
	c.mu.Lock()
	select {
	case <-c.closed:
		c.mu.Unlock()
		return nil
	default:
	}
	close(c.closed)
	c.mu.Unlock()
	// Close the brokers without holding c.mu: their ack goroutines take it
	// (removeAckContext) while delivering acks.
	c.brokers.Close()
	return nil
}

func (c *client) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

// CreateStream creates a new stream. Name is the stream identifier, unique in
// the cluster. It returns ErrStreamExists if a stream with the given name
// already exists.
func (c *client) CreateStream(ctx context.Context, name string, options ...StreamOption) error {
	opts := &StreamOptions{}
	for _, opt := range options {
		if err := opt(opts); err != nil {
			return err
		}
	}

	req := opts.newRequest(name)
	err := c.doResilientRPC(ctx, func(client proto.APIClient) error {
		_, err := client.CreateStream(ctx, req)
		return err
	})
	if status.Code(err) == codes.AlreadyExists {
		return ErrStreamExists
	}
	return err
}

// DeleteStream deletes a stream and all of its partitions. Name is the stream
// identifier, globally unique.
func (c *client) DeleteStream(ctx context.Context, name string) error {
	req := &proto.DeleteStreamRequest{Name: name}
	err := c.doResilientRPC(ctx, func(client proto.APIClient) error {
		_, err := client.DeleteStream(ctx, req)
		return err
	})
	if status.Code(err) == codes.NotFound {
		return ErrNoSuchStream
	}
	return err
}

// PauseOptions are used to setup stream pausing.
type PauseOptions struct {
	// Partitions sets the list of partitions to pause or all of them if
	// nil/empty.
	Partitions []int32

	// ResumeAll will resume all partitions in the stream if one of them is
	// published to instead of resuming only that partition.
	ResumeAll bool
}

// PauseOption is a function on the PauseOptions for a pause call. These are
// used to configure particular pausing options.
type PauseOption func(*PauseOptions) error

// PausePartitions sets the list of partition to pause or all of them if
// nil/empty.
func PausePartitions(partitions ...int32) PauseOption {
	return func(o *PauseOptions) error {
		o.Partitions = partitions
		return nil
	}
}

// ResumeAll will resume all partitions in the stream if one of them is
// published to instead of resuming only that partition.
func ResumeAll() PauseOption {
	return func(o *PauseOptions) error {
		o.ResumeAll = true
		return nil
	}
}

// PauseStream pauses a stream and some or all of its partitions. Name is the
// stream identifier, globally unique. It returns an ErrNoSuchPartition if the
// given stream or partition does not exist. By default, this will pause all
// partitions. A partition is resumed when it is published to via the
// Liftbridge Publish API or ResumeAll is enabled and another partition in the
// stream is published to.
func (c *client) PauseStream(ctx context.Context, name string, options ...PauseOption) error {
	opts := &PauseOptions{}
	for _, opt := range options {
		if err := opt(opts); err != nil {
			return err
		}
	}

	req := &proto.PauseStreamRequest{
		Name:       name,
		Partitions: opts.Partitions,
		ResumeAll:  opts.ResumeAll,
	}
	err := c.doResilientRPC(ctx, func(client proto.APIClient) error {
		_, err := client.PauseStream(ctx, req)
		return err
	})
	if status.Code(err) == codes.NotFound {
		return ErrNoSuchPartition
	}
	return err
}

// ReadonlyOptions are used to setup stream readonly operations.
type ReadonlyOptions struct {
	// Partitions sets the list of partitions on which to set the readonly flag
	// or all of them if nil/empty.
	Partitions []int32

	// Readwrite defines if the partitions should be set to readonly (false) or
	// to readwrite (true). This field is called readwrite and not readonly so
	// that the default value corresponds to "enable readonly".
	Readwrite bool
}

// ReadonlyOption is a function on the ReadonlyOptions for a set readonly call.
// These are used to configure particular set readonly options.
type ReadonlyOption func(*ReadonlyOptions) error

// ReadonlyPartitions sets the list of partition on which to set the readonly
// flag or all of them if nil/empty.
func ReadonlyPartitions(partitions ...int32) ReadonlyOption {
	return func(o *ReadonlyOptions) error {
		o.Partitions = partitions
		return nil
	}
}

// Readonly defines if the partitions should be set to readonly or to readwrite.
func Readonly(readonly bool) ReadonlyOption {
	return func(o *ReadonlyOptions) error {
		o.Readwrite = !readonly
		return nil
	}
}

// SetStreamReadonly sets the readonly flag on a stream and some or all of
// its partitions. Name is the stream identifier, globally unique. It
// returns an ErrNoSuchPartition if the given stream or partition does not
// exist. By default, this will set the readonly flag on all partitions.
// Subscribers to a readonly partition will see their subscription ended
// with a ErrReadonlyPartition error once all messages currently in the
// partition have been read.
func (c *client) SetStreamReadonly(ctx context.Context, name string, options ...ReadonlyOption) error {
	opts := &ReadonlyOptions{}
	for _, opt := range options {
		if err := opt(opts); err != nil {
			return err
		}
	}

	req := &proto.SetStreamReadonlyRequest{
		Name:       name,
		Partitions: opts.Partitions,
		Readonly:   !opts.Readwrite,
	}
	err := c.doResilientRPC(ctx, func(client proto.APIClient) error {
		_, err := client.SetStreamReadonly(ctx, req)
		return err
	})
	if status.Code(err) == codes.NotFound {
		return ErrNoSuchPartition
	}
	return err
}

// SubscriptionOptions are used to control a subscription's behavior.
type SubscriptionOptions struct {
	// StartPosition controls where to begin consuming from in the stream.
	StartPosition StartPosition

	// StartOffset sets the stream offset to begin consuming from.
	StartOffset int64

	// StartTimestamp sets the stream start position to the given timestamp.
	StartTimestamp time.Time

	// StopPosition controls where to stop consuming in the stream.
	StopPosition StopPosition

	// StopOffset sets the stream offset to stop consuming at.
	StopOffset int64

	// StopTimestamp sets the stream stop position to the given timestamp.
	StopTimestamp time.Time

	// Partition sets the stream partition to consume.
	Partition int32

	// ReadISRReplica sets client's ability to subscribe from a random ISR.
	ReadISRReplica bool

	// Resume controls if a paused partition can be resumed before
	// subscription.
	Resume bool

	// Consumer group fields.
	groupID    string
	consumerID string
	groupEpoch uint64
}

// SubscriptionOption is a function on the SubscriptionOptions for a
// subscription. These are used to configure particular subscription options.
type SubscriptionOption func(*SubscriptionOptions) error

// StartAtOffset sets the desired start offset to begin consuming from in the
// stream.
func StartAtOffset(offset int64) SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		o.StartPosition = StartPosition(proto.StartPosition_OFFSET)
		o.StartOffset = offset
		return nil
	}
}

// StartAtTime sets the desired timestamp to begin consuming from in the
// stream.
func StartAtTime(start time.Time) SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		o.StartPosition = StartPosition(proto.StartPosition_TIMESTAMP)
		o.StartTimestamp = start
		return nil
	}
}

// StartAtTimeDelta sets the desired timestamp to begin consuming from in the
// stream using a time delta in the past.
func StartAtTimeDelta(ago time.Duration) SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		o.StartPosition = StartPosition(proto.StartPosition_TIMESTAMP)
		o.StartTimestamp = time.Now().Add(-ago)
		return nil
	}
}

// StartAtNewOnly sets the subscription start position to receive only new
// messages received in the stream.
func StartAtNewOnly() SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		o.StartPosition = StartPosition(proto.StartPosition_NEW_ONLY)
		return nil
	}
}

// StartAtLatestReceived sets the subscription start position to the last
// message received in the stream.
func StartAtLatestReceived() SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		o.StartPosition = StartPosition(proto.StartPosition_LATEST)
		return nil
	}
}

// StartAtEarliestReceived sets the subscription start position to the earliest
// message received in the stream.
func StartAtEarliestReceived() SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		o.StartPosition = StartPosition(proto.StartPosition_EARLIEST)
		return nil
	}
}

// StopAtOffset sets the desired stop offset to stop consuming at in the stream.
func StopAtOffset(offset int64) SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		o.StopPosition = StopPosition(proto.StopPosition_STOP_OFFSET)
		o.StopOffset = offset
		return nil
	}
}

// StopAtTime sets the desired timestamp to stop consuming at in the stream.
func StopAtTime(stop time.Time) SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		if stop.After(time.Now()) {
			return errors.New("stop time cannot be in the future")
		}

		o.StopPosition = StopPosition(proto.StopPosition_STOP_TIMESTAMP)
		o.StopTimestamp = stop
		return nil
	}
}

// StopAtLatestReceived sets the subscription stop position to the last
// message received in the stream.
func StopAtLatestReceived() SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		o.StopPosition = StopPosition(proto.StopPosition_STOP_LATEST)
		return nil
	}
}

// ReadISRReplica sets read replica option. If true, the client will request
// subscription from an random ISR replica instead of subscribing explicitly
// to partition's leader. As a random ISR replica is given, it may well be the
// partition's leader itself.
func ReadISRReplica() SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		o.ReadISRReplica = true
		return nil
	}
}

// Resume controls if a paused partition can be resumed before subscription. If
// true, subscribing to a paused partition will resume it before subscribing to
// it instead of failing.
func Resume() SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		o.Resume = true
		return nil
	}
}

// Partition specifies the stream partition to consume. If not set, this
// defaults to 0.
func Partition(partition int32) SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		if partition < 0 {
			return fmt.Errorf("invalid partition: %d", partition)
		}
		o.Partition = partition
		return nil
	}
}

// consumer specifies this subscribe request is for a consumer group member.
func consumer(groupID, consumerID string, epoch uint64) SubscriptionOption {
	return func(o *SubscriptionOptions) error {
		if groupID == "" {
			return errors.New("group id cannot be empty")
		}
		if consumerID == "" {
			return errors.New("consumer id cannot be empty")
		}
		o.groupID = groupID
		o.consumerID = consumerID
		o.groupEpoch = epoch
		return nil
	}
}

// Subscribe creates an ephemeral subscription for the given stream. It
// begins receiving messages starting at the configured position and waits
// for new messages when it reaches the end of the stream. The default
// start position is the end of the stream.
// ErrNoSuchPartition is returned if the given stream or partition does not
// exist.
// ErrReadonlyPartition is return to subscribers when all messages have been
// read from a read only stream, or when the configured stop position is
// reached.
// Use a cancelable Context to close a subscription.
func (c *client) Subscribe(ctx context.Context, streamName string, handler Handler,
	options ...SubscriptionOption) (err error) {

	opts := &SubscriptionOptions{}
	for _, opt := range options {
		if err := opt(opts); err != nil {
			return err
		}
	}

	stream, err := c.subscribe(ctx, streamName, opts)
	if err != nil {
		return err
	}

	go c.dispatchStream(ctx, streamName, stream, *opts, handler, 0)
	return nil
}

// Publish publishes a new message to the Liftbridge stream. The partition that
// gets published to is determined by the provided partition or Partitioner
// passed through MessageOptions, if any. If a partition or Partitioner is not
// provided, this defaults to the base partition.
//
// If the AckPolicy is not NONE, this will synchronously block until the ack is
// received. If the ack is not received in time, ErrAckTimeout is returned. If
// AckPolicy is NONE, this returns nil on success. An ErrReadonlyPartition error
// is returned if the partition is readonly.
func (c *client) Publish(ctx context.Context, stream string, value []byte,
	options ...MessageOption) (*Ack, error) {

	opts := &MessageOptions{Headers: make(map[string][]byte)}

	// set expected offset to -1 to inicate next offset.
	// this will keep clients that are not yet providing support for Optimistic Concurrency Control
	// to operate normally.
	opts.ExpectedOffset = -1

	for _, opt := range options {
		opt(opts)
	}

	if opts.AckPolicy == AckPolicy(proto.AckPolicy_NONE) {
		// Fire and forget.
		err := c.publishAsync(ctx, stream, value, nil, opts)
		return nil, err
	}

	// Publish and wait for ack.
	var (
		ackCh   = make(chan *Ack, 1)
		errorCh = make(chan error, 1)
	)
	err := c.publishAsync(ctx, stream, value, func(ack *Ack, err error) {
		if err != nil {
			errorCh <- err
			return
		}
		ackCh <- ack
	}, opts)
	if err != nil {
		return nil, err
	}

	select {
	case ack := <-ackCh:
		return ack, nil
	case err := <-errorCh:
		return nil, err
	}
}

// PublishAsync publishes a new message to the Liftbridge stream and
// asynchronously processes the ack or error for the message.
func (c *client) PublishAsync(ctx context.Context, stream string, value []byte,
	ackHandler AckHandler, options ...MessageOption) error {

	opts := &MessageOptions{Headers: make(map[string][]byte)}

	// set expected offset to -1 to inicate next offset.
	// this will keep clients that are not yet providing support for Optimistic Concurrency Control
	// to operate normally.
	opts.ExpectedOffset = -1

	for _, opt := range options {
		opt(opts)
	}
	return c.publishAsync(ctx, stream, value, ackHandler, opts)
}

func (c *client) publishAsync(ctx context.Context, streamName string, value []byte,
	ackHandler AckHandler, opts *MessageOptions) error {

	if c.isClosed() {
		return ErrClientClosed
	}
	if opts.CorrelationID == "" {
		opts.CorrelationID = newID()
	}

	req, err := c.newPublishRequest(ctx, streamName, value, opts)
	if err != nil {
		return err
	}

	var ackDeadline time.Time
	if ackHandler != nil {
		// The ack timeout runs from now: time spent waiting to send counts.
		ackDeadline = time.Now().Add(c.opts.AckWaitTime)
		if deadline, ok := ctx.Deadline(); ok {
			ackDeadline = deadline
		}
		// Register the handler before sending (the ack may come back before
		// Send returns), but start the ack timeout only once the message is
		// sent: a failed send is reported by the returned error alone.
		c.mu.Lock()
		c.ackContexts[req.CorrelationId] = &ackContext{handler: ackHandler}
		c.mu.Unlock()
	}

	// Send through the broker the stream partition hashes to; if it's down,
	// through the next one (any broker accepts any publish). With none up,
	// wait within ctx, or AckWaitTime if ctx has no deadline.
	var exclude map[*broker]uint64
	for i := 0; i < 5; i++ {
		b, e := c.brokers.pick(ctx, streamName, req.Partition, exclude, c.opts.AckWaitTime)
		if e != nil {
			err = e
			break
		}
		gen, e := b.send(ctx, req)
		if e == nil {
			if ackHandler != nil {
				// Tag only once sent: a send that fails must not be failed
				// again by its stream's end. If the stream already ended,
				// its failure may have missed this publish: fail it now.
				c.tagAckContext(req.CorrelationId, b, gen)
				if !b.isCurrent(gen) {
					go c.streamFailed(b, gen)
				}
				c.startAckTimeout(req.CorrelationId, time.Until(ackDeadline))
			}
			return nil
		}
		err = e
		if e == errBrokerDown || e == io.EOF || status.Code(e) == codes.Unavailable {
			if exclude == nil {
				exclude = make(map[*broker]uint64)
			}
			exclude[b] = gen
			continue
		}
		if status.Code(e) == codes.FailedPrecondition {
			err = ErrReadonlyPartition
		}
		break
	}

	// The send failed: the caller gets the error, so the handler must never
	// be called for this message (not even by the ack timeout).
	c.removeAckContext(req.CorrelationId)
	if err == errBrokerDown || err == io.EOF {
		err = ErrNoBrokers
	}
	return err
}

// tagAckContext records the broker and stream generation a publish is sent
// on, so its handler can be failed at once if that stream ends.
func (c *client) tagAckContext(cid string, broker *broker, gen uint64) {
	c.mu.Lock()
	if ack := c.ackContexts[cid]; ack != nil {
		ack.broker, ack.gen = broker, gen
	}
	c.mu.Unlock()
}

// streamFailed fails the publishes sent on the broker's stream generation that
// are still waiting for an ack: the stream ended, so their acks won't come.
func (c *client) streamFailed(broker *broker, gen uint64) {
	var failed []*ackContext
	c.mu.Lock()
	for cid, ack := range c.ackContexts {
		if ack.broker == broker && ack.gen == gen {
			delete(c.ackContexts, cid)
			if ack.timer != nil {
				ack.timer.Stop()
			}
			failed = append(failed, ack)
		}
	}
	c.mu.Unlock()
	for _, ack := range failed {
		if ack.handler != nil {
			ack.handler(nil, ErrBrokerUnavailable)
		}
	}
}

// refreshBrokers refreshes the set of brokers only, for the background
// refresher: the streams are refreshed when a lookup needs them
// (updateMetadata), so a cluster with many streams isn't sent every interval.
func (c *client) refreshBrokers(ctx context.Context) {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	metadata, err := c.metadata.updateBrokers(ctx)
	if err != nil {
		return
	}
	if err := c.brokers.Update(c.metadata.getMetadataAddrs()); err != nil {
		return
	}
	c.brokers.setPartitionCounts(metadata)
	c.brokers.measureLatencies()
}

// requestRefresh asks the refresher for a metadata refresh (a broker went up
// or down).
func (c *client) requestRefresh() {
	select {
	case c.refresh <- struct{}{}:
	default:
	}
}

// refreshLoop refreshes the metadata, and with it the set of brokers: when
// asked (at most once per refreshDebounce) and every MetadataRefreshInterval.
func (c *client) refreshLoop() {
	var tick <-chan time.Time
	if c.opts.MetadataRefreshInterval > 0 {
		ticker := time.NewTicker(c.opts.MetadataRefreshInterval)
		defer ticker.Stop()
		tick = ticker.C
	}
	// Connect just fetched the metadata: drop refresh requests made while
	// connecting (brokers coming up).
	select {
	case <-c.refresh:
	default:
	}
	last := time.Now()
	for {
		select {
		case <-c.closed:
			return
		case <-tick:
		case <-c.refresh:
			if wait := refreshDebounce - time.Since(last); wait > 0 {
				select {
				case <-time.After(wait):
				case <-c.closed:
					return
				}
			}
		}
		last = time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), refreshTimeout)
		c.refreshBrokers(ctx)
		cancel()
	}
}

// FetchMetadata returns cluster metadata including broker and stream
// information.
func (c *client) FetchMetadata(ctx context.Context, options ...MetadataOption) (
	*Metadata, error) {

	opts := new(MetadataOptions)
	for _, opt := range options {
		if err := opt(opts); err != nil {
			return nil, err
		}
	}

	return c.metadata.update(ctx, opts.Streams, opts.ConsumerGroups, opts.replaceCache)
}

// FetchPartitionMetadata returns the metadata of the partition. This is sent to
// the partition's leader
func (c *client) FetchPartitionMetadata(ctx context.Context, stream string, partition int32) (*PartitionInfo, error) {
	var (
		req           = &proto.FetchPartitionMetadataRequest{Stream: stream, Partition: partition}
		partitionInfo = &PartitionInfo{}
		// ErrBrokerNotFound indicates that a given broker is not found in cached metadata
		ErrBrokerNotFound = errors.New("Broker is not found in cached metadata")
	)

	err := c.doResilientLeaderRPC(ctx, func(client proto.APIClient) error {
		resp, err := client.FetchPartitionMetadata(ctx, req)
		if err != nil {
			return err
		}
		// Get broker info from metadata
		brokers := c.metadata.get().brokers

		metadata := resp.GetMetadata()
		leader := metadata.GetLeader()
		replicas := metadata.GetReplicas()
		isr := metadata.GetIsr()

		// complement replicas, isr with broker info

		replicasInfo := make([]*BrokerInfo, 0, len(replicas))
		isrInfo := make([]*BrokerInfo, 0, len(isr))

		// populate replicasInfo
		for _, replica := range replicas {
			replicaBroker, exist := brokers[replica]
			if exist == false {
				return ErrBrokerNotFound
			}
			replicasInfo = append(replicasInfo, replicaBroker)
		}

		// populate isrInfo
		for _, isr := range isr {
			isrBroker, exist := brokers[isr]
			if exist == false {
				return ErrBrokerNotFound
			}
			isrInfo = append(isrInfo, isrBroker)
		}

		leaderInfo, exist := brokers[leader]

		if exist == false {
			return ErrBrokerNotFound
		}

		partitionInfo.id = metadata.GetId()
		partitionInfo.leader = leaderInfo
		partitionInfo.replicas = replicasInfo
		partitionInfo.isr = isrInfo
		partitionInfo.highWatermark = metadata.GetHighWatermark()
		partitionInfo.newestOffset = metadata.GetNewestOffset()
		partitionInfo.paused = metadata.GetPaused()
		partitionInfo.messagesReceivedTimestamps = protoToEventTimestamps(metadata.GetMessagesReceivedTimestamps())
		partitionInfo.pauseTimestamps = protoToEventTimestamps(metadata.GetPauseTimestamps())
		partitionInfo.readonlyTimestamps = protoToEventTimestamps(metadata.GetReadonlyTimestamps())

		return nil
	}, stream, partition)

	if err != nil {
		return nil, err
	}
	return partitionInfo, nil
}

// CreateConsumer creates a consumer that is part of a consumer group which
// consumes a set of streams. Liftbridge handles assigning partitions to the
// group members and tracking the group's position in the streams.
func (c *client) CreateConsumer(groupID string, options ...ConsumerOption) (*Consumer, error) {
	return c.newConsumer(groupID, options)
}

// SetCursor persists a cursor position for a particular stream partition.
// This can be used to checkpoint a consumer's position in a stream to resume
// processing later.
func (c *client) SetCursor(ctx context.Context, id, stream string, partition int32, offset int64) error {
	req := &proto.SetCursorRequest{
		Stream:    stream,
		Partition: partition,
		CursorId:  id,
		Offset:    offset,
	}
	cursorsPartition, err := c.getCursorsPartition(ctx, c.getCursorKey(id, stream, partition))
	if err != nil {
		return err
	}
	return c.doResilientLeaderRPC(ctx, func(client proto.APIClient) error {
		_, err := client.SetCursor(ctx, req)
		return err
	}, cursorsStream, cursorsPartition)
}

// FetchCursor retrieves a cursor position for a particular stream partition.
// It returns -1 if the cursor does not exist.
func (c *client) FetchCursor(ctx context.Context, id, stream string, partition int32) (int64, error) {
	var (
		req = &proto.FetchCursorRequest{
			Stream:    stream,
			Partition: partition,
			CursorId:  id,
		}
		offset int64
	)
	cursorsPartition, err := c.getCursorsPartition(ctx, c.getCursorKey(id, stream, partition))
	if err != nil {
		return 0, err
	}
	err = c.doResilientLeaderRPC(ctx, func(client proto.APIClient) error {
		resp, err := client.FetchCursor(ctx, req)
		if err != nil {
			return err
		}
		offset = resp.Offset
		return nil
	}, cursorsStream, cursorsPartition)
	return offset, err
}

func (c *client) getCursorKey(cursorID, streamName string, partitionID int32) []byte {
	return []byte(fmt.Sprintf("%s,%s,%d", cursorID, streamName, partitionID))
}

func (c *client) getCursorsPartition(ctx context.Context, cursorKey []byte) (int32, error) {
	// Make sure we have metadata for the cursors stream and, if not, update it.
	metadata, err := c.waitForStreamMetadata(ctx, cursorsStream)
	if err != nil {
		return 0, err
	}

	stream := metadata.GetStream(cursorsStream)
	if stream == nil {
		return 0, errors.New("cursors stream does not exist")
	}

	return int32(hasher(cursorKey) % uint32(len(stream.Partitions()))), nil
}

// startAckTimeout reports ErrAckTimeout to the publish's handler if its ack
// hasn't arrived within timeout.
func (c *client) startAckTimeout(cid string, timeout time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ack := c.ackContexts[cid]
	if ack == nil {
		// The ack already arrived.
		return
	}
	ack.timer = time.AfterFunc(timeout, func() {
		ackCtx := c.removeAckContext(cid)
		// Ack was processed before timeout finished.
		if ackCtx == nil {
			return
		}
		if ackCtx.handler != nil {
			ackCtx.handler(nil, ErrAckTimeout)
		}
	})
}

func (c *client) removeAckContext(cid string) *ackContext {
	var timer *time.Timer
	c.mu.Lock()
	ctx := c.ackContexts[cid]
	if ctx != nil {
		timer = ctx.timer
		delete(c.ackContexts, cid)
	}
	c.mu.Unlock()
	// Cancel ack timeout if any.
	if timer != nil {
		timer.Stop()
	}
	return ctx
}

func (c *client) ackReceived(resp *proto.PublishResponse) {
	ctx := c.removeAckContext(resp.CorrelationId)
	if ctx == nil || ctx.handler == nil {
		return
	}
	if resp.AsyncError != nil {
		// The server sends an empty Ack alongside errors for old clients.
		ctx.handler(nil, asyncErrorFromProto(resp.AsyncError))
		return
	}
	ctx.handler(ackFromProto(resp.Ack), nil)
}

func (c *client) newPublishRequest(ctx context.Context, stream string, value []byte,
	opts *MessageOptions) (*proto.PublishRequest, error) {

	// Determine which partition to publish to.
	partition, err := c.partition(ctx, stream, opts.Key, value, opts)
	if err != nil {
		return nil, err
	}

	return &proto.PublishRequest{
		Stream:         stream,
		Partition:      partition,
		Key:            opts.Key,
		Value:          value,
		Headers:        opts.Headers,
		CorrelationId:  opts.CorrelationID,
		AckPolicy:      opts.AckPolicy.toProto(),
		ExpectedOffset: opts.ExpectedOffset,
	}, nil
}

// partition determines the partition ID to publish the message to. If a
// partition was explicitly provided, it will be returned. If a Partitioner was
// provided, it will be used to compute the partition. Otherwise, 0 will be
// returned.
func (c *client) partition(ctx context.Context, stream string, key, value []byte,
	opts *MessageOptions) (int32, error) {

	var partition int32
	// If a partition is explicitly provided, use it.
	if opts.Partition != nil {
		partition = *opts.Partition
	} else if opts.Partitioner != nil {
		// Make sure we have metadata for the stream and, if not, update it.
		metadata, err := c.waitForStreamMetadata(ctx, stream)
		if err != nil {
			return 0, err
		}
		partition = opts.Partitioner.Partition(stream, key, value, metadata)
	}
	return partition, nil
}

func (c *client) waitForStreamMetadata(ctx context.Context, stream string) (*Metadata, error) {
	for i := 0; i < 5; i++ {
		metadata := c.metadata.get()
		if metadata.hasStreamMetadata(stream) {
			return metadata, nil
		}
		sleepContext(ctx, 50*time.Millisecond)
		c.updateMetadata(ctx)
	}
	return nil, fmt.Errorf("no metadata for stream %s", stream)
}

func (c *client) subscribe(ctx context.Context, stream string,
	opts *SubscriptionOptions) (proto.API_SubscribeClient, error) {
	var (
		client   proto.APIClient
		st       proto.API_SubscribeClient
		err      error
		consumer *proto.Consumer
	)

	if opts.groupID != "" {
		consumer = &proto.Consumer{
			GroupId:    opts.groupID,
			GroupEpoch: opts.groupEpoch,
			ConsumerId: opts.consumerID,
		}
	}

	req := &proto.SubscribeRequest{
		Stream:         stream,
		StartPosition:  opts.StartPosition.toProto(),
		StartOffset:    opts.StartOffset,
		StartTimestamp: opts.StartTimestamp.UnixNano(),
		StopPosition:   opts.StopPosition.toProto(),
		StopOffset:     opts.StopOffset,
		StopTimestamp:  opts.StopTimestamp.UnixNano(),
		Partition:      opts.Partition,
		ReadISRReplica: opts.ReadISRReplica,
		Resume:         opts.Resume,
		Consumer:       consumer,
	}

	for i := 0; i < 5; i++ {
		client, err = c.getAPIClientForPartition(stream, opts.Partition, opts.ReadISRReplica)
		if err != nil {
			sleepContext(ctx, time.Duration(10+i*50)*time.Millisecond)
			c.updateMetadata(ctx)
			continue
		}

		st, err = client.Subscribe(ctx, req)
		if err != nil {
			if status.Code(err) == codes.Unavailable {
				sleepContext(ctx, time.Duration(10+i*50)*time.Millisecond)
				c.updateMetadata(ctx)
				continue
			}
			return nil, err
		}

		// The server will either send an empty message, indicating the
		// subscription was successfully created, or an error.
		_, err = st.Recv()
		if status.Code(err) == codes.FailedPrecondition {
			// This indicates the server was not the stream leader. Refresh
			// metadata and retry after waiting a bit.
			sleepContext(ctx, time.Duration(10+i*50)*time.Millisecond)
			c.updateMetadata(ctx)
			continue
		}
		if err != nil {
			switch status.Code(err) {
			case codes.Unavailable:
				sleepContext(ctx, time.Duration(10+i*50)*time.Millisecond)
				c.updateMetadata(ctx)
				continue
			case codes.NotFound:
				err = ErrNoSuchPartition
			case codes.ResourceExhausted:
				err = ErrReadonlyPartition
			}

			return nil, err
		}
		return st, nil
	}
	return nil, err
}

// dispatchStream delivers a subscription's messages to its handler and
// resubscribes when the stream breaks. quickFailures counts the previous
// streams of this subscription that broke within resubscribeQuickFailure of
// starting; it grows the wait before resubscribing, so a stream that keeps
// breaking right away doesn't resubscribe in a tight loop.
func (c *client) dispatchStream(ctx context.Context, streamName string,
	stream proto.API_SubscribeClient, initOpts SubscriptionOptions, handler Handler,
	quickFailures int) {
	var (
		lastOffset  int64 = -1
		lastError   error
		resubscribe bool
		closed      bool
		started     = time.Now()
	)
LOOP:
	for {
		var (
			msg, err = stream.Recv()
			code     = status.Code(err)
		)
		if msg != nil {
			lastOffset = msg.Offset
		}
		if err != nil {
			lastError = err
		}
		if code == codes.Canceled && ctx.Err() == nil && !c.isClosed() {
			// The stream was cancelled but not by the caller or Close: its
			// connection was closed under it. Resubscribe.
			resubscribe = true
			break LOOP
		}
		if err == nil || (err != nil && code != codes.Canceled) {
			switch code {
			case codes.Unavailable:
				// This indicates the server went away or the connection was
				// closed. Attempt to resubscribe to the stream leader starting
				// at the last received offset unless the connection has been
				// closed.
				c.mu.RLock()
				closed = c.isClosed()
				c.mu.RUnlock()
				if !closed {
					resubscribe = true
				}
				break LOOP
			case codes.NotFound:
				// Indicates the stream was deleted.
				err = ErrStreamDeleted
			case codes.FailedPrecondition:
				// Indicates the partition was paused.
				err = ErrPartitionPaused
			case codes.ResourceExhausted:
				// Indicates the end of a readonly partition has been reached.
				err = ErrReadonlyPartition
			}
			handler(messageFromProto(msg), err)
		}
		if err != nil {
			break
		}
	}

	// Attempt to resubscribe to the stream leader starting at the last
	// received offset. Do this in a loop with a backoff since it may take
	// some time for the leader to failover.
	if resubscribe {
		deadline := time.Now().Add(c.opts.ResubscribeWaitTime)
		if time.Since(started) < resubscribeQuickFailure {
			quickFailures++
			sleepContext(ctx, resubscribeBackoff(quickFailures))
		} else {
			quickFailures = 0
		}

		newOpts := initOpts
		if lastOffset != -1 {
			// At least one message received we need to restart fetching messages after this one
			// else we keep the initial start position, Must keep option to keep track of other options
			// partitions /  end pointer of subscriptions....
			// intentionnaly ignoring error
			_ = StartAtOffset(lastOffset + 1)(&newOpts)
		}
		for time.Now().Before(deadline) && !closed && ctx.Err() == nil {
			newStream, err := c.subscribe(ctx, streamName, &newOpts)
			if err == nil {
				go c.dispatchStream(ctx, streamName, newStream, newOpts, handler, quickFailures)
				return
			}
			sleepContext(ctx, time.Second+(time.Duration(rand.Intn(500))*time.Millisecond))
			c.mu.RLock()
			closed = c.isClosed()
			c.mu.RUnlock()
		}
		// Report the failure, unless the subscription was ended on purpose.
		if !closed && ctx.Err() == nil && !c.isClosed() {
			handler(nil, lastError)
		}
	}
}

// resubscribeQuickFailure is how long a subscription stream must have lived
// for its failure not to count as a quick failure (see dispatchStream).
const resubscribeQuickFailure = time.Second

// resubscribeBackoff returns the wait before resubscribing after the given
// number of consecutive quick failures: 100ms doubling up to 5s, plus up to
// 50% jitter.
func resubscribeBackoff(quickFailures int) time.Duration {
	backoff := 100 * time.Millisecond
	for i := 1; i < quickFailures && backoff < 5*time.Second; i++ {
		backoff *= 2
	}
	if backoff > 5*time.Second {
		backoff = 5 * time.Second
	}
	return backoff + time.Duration(rand.Int63n(int64(backoff)/2+1))
}

// getAPIClient returns the API client for the given partition.
func (c *client) getAPIClientForPartition(stream string, partition int32, readISRReplica bool) (proto.APIClient, error) {
	addr, err := c.metadata.getAddrForPartition(stream, partition, readISRReplica, c.brokers.isUp)
	if err != nil {
		return nil, err
	}
	return c.getAPIClient(addr)
}

// getAPIClientForBroker returns the API client for the given broker.
func (c *client) getAPIClientForBroker(id string) (proto.APIClient, error) {
	addr, err := c.metadata.getAddrForBroker(id)
	if err != nil {
		return nil, err
	}
	return c.getAPIClient(addr)
}

func (c *client) getAPIClient(addr string) (proto.APIClient, error) {
	client, err := c.brokers.FromAddr(addr)
	if err != nil {
		return nil, err
	}
	return client, nil
}

func (c *client) updateMetadata(ctx context.Context) (*Metadata, error) {
	// TODO: remove this and have FetchMetadata update brokers?
	var (
		metadata *Metadata
		err      error
	)
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	if metadata, err = c.metadata.update(ctx, nil, nil, true); err != nil {
		return nil, err
	}
	if err = c.brokers.Update(c.metadata.getMetadataAddrs()); err != nil {
		return nil, err
	}
	c.brokers.setPartitionCounts(metadata)
	return metadata, nil
}

// doResilientRPC executes the given RPC and performs retries if it fails due
// to the broker being unavailable, cycling through the known broker list.
func (c *client) doResilientRPC(ctx context.Context, rpc func(client proto.APIClient) error) (err error) {
	var client proto.APIClient

	for i := 0; i < 10; i++ {
		client, err = c.brokers.ChooseBroker(c.opts.ServerSelection)
		if err != nil {
			// No broker is up: wait for one, within ctx (at most
			// defaultConnectTimeout when ctx has no deadline).
			waitCtx := ctx
			if _, ok := ctx.Deadline(); !ok {
				var cancel context.CancelFunc
				waitCtx, cancel = context.WithTimeout(ctx, defaultConnectTimeout)
				err = c.brokers.waitUp(waitCtx)
				cancel()
			} else {
				err = c.brokers.waitUp(waitCtx)
			}
			if err != nil {
				return
			}
			continue
		}
		if err = rpc(client); status.Code(err) == codes.Unavailable {
			sleepContext(ctx, 50*time.Millisecond)
			continue
		}
		break
	}
	return
}

// doResilientLeaderRPC sends the given RPC to the partition leader and
// performs retries if it fails due to the broker being unavailable.
func (c *client) doResilientLeaderRPC(ctx context.Context, rpc func(client proto.APIClient) error,
	stream string, partition int32) (err error) {

	var (
		client proto.APIClient
	)
	for i := 0; i < 5; i++ {
		client, err = c.getAPIClientForPartition(stream, partition, false)
		if err != nil {
			sleepContext(ctx, 50*time.Millisecond)
			c.updateMetadata(ctx)
			continue
		}
		err = rpc(client)
		if err != nil {
			if status.Code(err) == codes.Unavailable || status.Code(err) == codes.FailedPrecondition {
				sleepContext(ctx, 50*time.Millisecond)
				c.updateMetadata(ctx)
				continue
			}
		}
		break
	}
	return err
}

// protoToEventTimestamps returns an event's timestamps for a given proto
// partition event's timestamps.
func protoToEventTimestamps(timestamps *proto.PartitionEventTimestamps) PartitionEventTimestamps {
	var res PartitionEventTimestamps

	if timestamps == nil {
		return res
	}
	if timestamps.FirstTimestamp != 0 {
		res.firstTime = time.Unix(0, timestamps.FirstTimestamp)
	}
	if timestamps.LatestTimestamp != 0 {
		res.latestTime = time.Unix(0, timestamps.LatestTimestamp)
	}

	return res
}

// sleepContext performs a sleep that can be interrupted by a context.
func sleepContext(ctx context.Context, duration time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(duration):
	}
}
