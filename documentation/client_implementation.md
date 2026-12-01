---
id: client-implementation
title: Client Implementation Guidance
---

This documentation provides guidance on implementing a [client
library](clients.md) for the Liftbridge server. If information is missing or
inaccurate, feel free to make a PR fixing it.

## Generating gRPC API

Liftbridge relies on gRPC and Protocol Buffers (protobufs) for its API. Clients
talk to Liftbridge through this API only. The definitions are in
[`api/api.proto`](https://github.com/liftbridge-io/liftbridge/blob/master/api/api.proto) in the Liftbridge
repository. Refer to the [gRPC documentation](https://grpc.io/docs/) for
guidance on generating the gRPC code from the protobuf definitions for your
particular programming language. The repository also contains generated code:
Go in `client/api` (`github.com/liftbridge-io/liftbridge/client/v3/api`, used
by the official Go client, `github.com/liftbridge-io/liftbridge/client/v3`) and
Python in `api/py` (it needs `protobuf` 7.35.1 or later). For other languages,
generate the code from `api/api.proto` and vendor it alongside your client
library.

Generating the gRPC API results in a low-level client that can be used to talk
to Liftbridge. However, it's useful to implement a higher-level client that
provides a more user-friendly abstraction. The remainder of this guide relates
to implementing a high-level client.

### API Version 3

This guide describes version 3 of the API. Version 3 identifies streams by
name only and has no NATS concepts. Compared to version 2, it removes:

- the `PublishToSubject` RPC;
- `subject` and `group` from `CreateStreamRequest`;
- `ackInbox` from `PublishRequest`, since acks come back on the `Publish` and
  `PublishAsync` RPCs;
- `subject`, `replySubject`, `ackInbox`, `correlationId`, and `ackPolicy` from
  `Message`;
- `partitionSubject`, `msgSubject`, and `ackInbox` from `Ack`, which gains a
  `partition` field;
- `subject` from `StreamMetadata`.

The protobuf package is still `proto`, so version 2 clients keep working
against a version 3 server for the features that still exist. Fields they send
that version 3 removed are ignored, and `PublishToSubject` returns an
`Unimplemented` gRPC error.

## Client Interface

A high-level client has the following operations:

| Operation | Description |
|:----|:----|
| [CreateStream](#createstream) | Creates a new stream with the given name |
| [DeleteStream](#deletestream) | Deletes a stream and all of its partitions |
| [PauseStream](#pausestream) | Pauses some or all of a stream's partitions until they are published to |
| [SetStreamReadonly](#setstreamreadonly) | Sets some or all of a stream's partitions as readonly or readwrite |
| [Subscribe](#subscribe) | Creates an ephemeral subscription for a given stream partition that messages are received on |
| [Publish](#publish) | Publishes a new message to a Liftbridge stream |
| [PublishAsync](#publishasync) | Publishes a new message to a Liftbridge stream asynchronously |
| [FetchMetadata](#fetchmetadata) | Retrieves metadata from the cluster |
| [FetchPartitionMetadata](#fetchpartitionmetadata) | Retrieves partition metadata from the partition leader |
| [SetCursor](#setcursor) | Persists a cursor position for a particular stream partition. |
| [FetchCursor](#fetchcursor) | Retrieves a cursor position for a particular stream partition. |
| CreateConsumer | Creates a member of a [consumer group](./consumer_groups.md) |
| [Close](#close) | Closes any client connections to Liftbridge |

Below is the interface definition of the Go Liftbridge client. We'll walk
through each of these operations in more detail below, except
`CreateConsumer`, which is covered in the [consumer groups
documentation](./consumer_groups.md).

```go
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
```

### CreateStream

```go
// CreateStream creates a new stream. Name is the stream identifier, unique in
// the cluster. It returns ErrStreamExists if a stream with the given name
// already exists.
func (c *client) CreateStream(ctx context.Context, name string, options ...StreamOption) error
```

`CreateStream` creates a new stream. Every stream is uniquely identified by its
name within the cluster. A stream name is 1 to 249 bytes of printable characters, with no leading or trailing
whitespace, and can't contain `/`, `\`, `,`, `<`, `>`, `:`, `"`, `|`, `?`, or
`*`, end with `.`, be `.` or `..`, or be a Windows device name such as `CON`
or `NUL` (stream names are directory names on every replica). The server rejects
other names with an `InvalidArgument` gRPC error, and a name that only differs
from an existing stream's by case or Unicode normalization (`Orders` and
`orders`) with `FailedPrecondition`. `AlreadyExists` means a stream with exactly
that name exists.

Streams are partitioned for increased parallelism. A stream with N partitions
has partitions numbered 0 through N-1, and clients address a partition by the
stream name and partition number. By default, streams consist of just a single
partition, partition 0.

Each stream partition has a server in the cluster that acts as the leader and
some set of followers which replicate the partition depending on the stream's
replication factor. Liftbridge handles the cases where leaders and followers
fail to maximize availability.

In the Go client example above, `CreateStream` takes three arguments:

| Argument | Type | Description | Required |
|:----|:----|:----|:----|
| context | context | A [context](https://golang.org/pkg/context/#Context) which is a Go idiom for passing things like a timeout, cancellation signal, and other values across API boundaries. For Liftbridge, this is primarily used for two things: request timeouts and cancellation. In other languages, this might be replaced by explicit arguments, optional named arguments, or other language-specific idioms. | language-dependent |
| name | string | A name string which uniquely identifies the stream in the Liftbridge cluster. Attempting to create another stream with the same name will result in an error. | yes |
| options | stream options | Zero or more stream options. These are used to pass in optional settings for the stream. This is a common [Go pattern](https://dave.cheney.net/2014/10/17/functional-options-for-friendly-apis) for implementing extensible APIs. In other languages, this might be replaced with a builder pattern or optional named arguments. These `CreateStream` options are described below. | language-dependent |

The stream options are the equivalent of optional named arguments used to
configure a stream. Supported options are:

| Option | Type | Description | Default |
|:----|:----|:----|:----|
| MaxReplication | bool | Sets the stream replication factor equal to the current number of servers in the cluster. This means all partitions for the stream will be fully replicated within the cluster. | false |
| ReplicationFactor | int | Sets the replication factor for the stream. The replication factor controls the number of servers a stream's partitions should be replicated to. For example, a value of 1 would mean only 1 server would have the data, and a value of 3 would mean 3 servers would have it. A value of -1 will signal to the server to set the replication factor equal to the current number of servers in the cluster (i.e. MaxReplication). | 1 |
| Partitions | int | Sets the number of partitions for the stream. | 1 |
| RetentionMaxBytes | int64 | The maximum size a stream's log can grow to, in bytes, before we will discard old log segments to free up space. A value of 0 indicates no limit. If this is not set, it takes the server default. |  |
| RetentionMaxMessages | int64 | The maximum size a stream's log can grow to, in number of messages, before we will discard old log segments to free up space. A value of 0 indicates no limit. If this is not set, it takes the server default. |  |
| RetentionMaxAge | time duration | The TTL for stream log segment files, after which they are deleted. A value of 0 indicates no TTL. If this is not set, it takes the server default.  |  |
| CleanerInterval | time duration | The frequency to check if a new stream log segment file should be rolled and whether any segments are eligible for deletion based on the retention policy or compaction if enabled. If this is not set, it takes the server default. |  |
| SegmentMaxBytes | int64 | The maximum size of a single stream log segment file in bytes. Retention is always done a file at a time, so a larger segment size means fewer files but less granular control over retention. If this is not set, it takes the server default. |  |
| SegmentMaxAge | time duration | The maximum time before a new stream log segment is rolled out. A value of 0 means new segments will only be rolled when segment.max.bytes is reached. Retention is always done a file at a time, so a larger value means fewer files but less granular control over retention. If this is not set, it takes the server default. |  |
| CompactMaxGoroutines | int32 | The maximum number of concurrent goroutines to use for compaction on a stream log (only applicable if compact.enabled is true). If this is not set, it takes the server default. |  |
| CompactEnabled | bool | Enable message compaction by key on the server for this stream. If this is not set, it takes the server default. |  |
| AutoPauseTime | time duration | The amount of time a stream partition can go idle, i.e. not receive a message, before it is automatically paused. If this is not set, it takes the server default. |  |
| AutoPauseDisableIfSubscribers | bool | Disables automatic partition pausing when there are subscribers. If this is not set, it takes the server default. |  |
| MinISR | int | The minimum number of replicas that must acknowledge a stream write before it can be committed. If this is not set, it takes the server default. |  |
| OptimisticConcurrencyControl | bool | Enables optimistic concurrency control on the stream: publishes are checked against their expected offset (see [Publish](#publish)). If this is not set, it takes the server default. |  |
| Encryption | bool | Enables encryption of data at rest on the server for the stream. If this is not set, it takes the server default. |  |

`CreateStream` returns/throws an error if the operation fails, specifically
`ErrStreamExists` if a stream with the given name already exists.

[Implementation Guidance](#createstream-implementation)

### DeleteStream

```go
// DeleteStream deletes a stream and all of its partitions. Name is the stream
// identifier, globally unique.
func (c *client) DeleteStream(ctx context.Context, name string) error
```

`DeleteStream` deletes a stream and all of its partitions. This will remove any
data stored on disk for the stream and all of its partitions.

In the Go client example above, `DeleteStream` takes two arguments:

| Argument | Type | Description | Required |
|:----|:----|:----|:----|
| context | context | A [context](https://golang.org/pkg/context/#Context) which is a Go idiom for passing things like a timeout, cancellation signal, and other values across API boundaries. For Liftbridge, this is primarily used for two things: request timeouts and cancellation. In other languages, this might be replaced by explicit arguments, optional named arguments, or other language-specific idioms. | language-dependent |
| name | string | The name of the stream to delete. | yes |

`DeleteStream` returns/throws an error if the operation fails, specifically
`ErrNoSuchStream` if the stream doesn't exist.

[Implementation Guidance](#deletestream-implementation)

### PauseStream

```go
// PauseStream pauses a stream and some or all of its partitions. Name is the
// stream identifier, globally unique. It returns an ErrNoSuchPartition if the
// given stream or partition does not exist. By default, this will pause all
// partitions. A partition is resumed when it is published to via the
// Liftbridge Publish API or ResumeAll is enabled and another partition in the
// stream is published to.
func (c *client) PauseStream(ctx context.Context, name string, options ...PauseOption) error
```

`PauseStream` pauses some or all of a stream's partitions. In effect, this
means stopping replication, closing any associated file handles, and generally
releasing any resources used in maintaining a partition. This can be done
selectively on partitions or the entirety of a stream.

A partition is paused until it is published to via the Liftbridge
[`Publish`](#publish) API or `ResumeAll` is enabled and another partition in
the stream is published to.

Different sets of partitions can be paused independently with subsequent
`PauseStream` requests to the same stream, and pausing partitions is an
idempotent operation. However, note that the stream will be updated with the
latest `ResumeAll` value specified on the request.

In the Go client example above, `PauseStream` takes three arguments:

| Argument | Type | Description | Required |
|:----|:----|:----|:----|
| context | context | A [context](https://golang.org/pkg/context/#Context) which is a Go idiom for passing things like a timeout, cancellation signal, and other values across API boundaries. For Liftbridge, this is primarily used for two things: request timeouts and cancellation. In other languages, this might be replaced by explicit arguments, optional named arguments, or other language-specific idioms. | language-dependent |
| name | string | The name of the stream to pause partitions for. | yes |
| options | pause options | Zero or more pause options. These are used to pass in optional settings for pausing the stream. This is a common [Go pattern](https://dave.cheney.net/2014/10/17/functional-options-for-friendly-apis) for implementing extensible APIs. In other languages, this might be replaced with a builder pattern or optional named arguments. These `PauseStream` options are described below. | language-dependent |

The pause options are the equivalent of optional named arguments used to
configure stream pausing. Supported options are:

| Option | Type | Description | Default |
|:----|:----|:----|:----|
| PausePartitions | list of ints | Specifies the stream partitions to pause. If not set, all partitions will be paused. | |
| ResumeAll | bool | Resume all partitions in the stream if any are published to instead of resuming only the partition published to. | false |

`PauseStream` returns/throws an error if the operation fails, specifically
`ErrNoSuchPartition` if the stream or partition(s) do not exist.

[Implementation Guidance](#pausestream-implementation)

### SetStreamReadonly

```go
// SetStreamReadonly sets the readonly flag on a stream and some or all of
// its partitions. Name is the stream identifier, globally unique. It
// returns an ErrNoSuchPartition if the given stream or partition does not
// exist. By default, this will set the readonly flag on all partitions.
// Subscribers to a readonly partition will see their subscription ended
// with a ErrReadonlyPartition error once all messages currently in the
// partition have been read.
func (c *client) SetStreamReadonly(ctx context.Context, name string, options ...ReadonlyOption) error
```

`SetStreamReadonly` sets some or all of a stream's partitions as readonly or
readwrite. Attempting to publish to a readonly partition will result in an
`ErrReadonlyPartition` error/exception. Subscribers consuming a readonly
partition will read up to the end of the partition and then receive an
`ErrReadonlyPartition` error.

In the Go client example above, `SetStreamReadonly` takes three arguments:

| Argument | Type | Description | Required |
|:----|:----|:----|:----|
| context | context | A [context](https://golang.org/pkg/context/#Context) which is a Go idiom for passing things like a timeout, cancellation signal, and other values across API boundaries. For Liftbridge, this is primarily used for two things: request timeouts and cancellation. In other languages, this might be replaced by explicit arguments, optional named arguments, or other language-specific idioms. | language-dependent |
| name | string | The name of the stream whose partitions to set the readonly flag for. | yes |
| options | readonly options | Zero or more readonly options. These are used to pass in optional settings for setting the readonly flag. This is a common [Go pattern](https://dave.cheney.net/2014/10/17/functional-options-for-friendly-apis) for implementing extensible APIs. In other languages, this might be replaced with a builder pattern or optional named arguments. These `SetStreamReadonly` options are described below. | language-dependent |

The readonly options are the equivalent of optional named arguments used to
configure readonly requests. Supported options are:

| Option | Type | Description | Default |
|:----|:----|:----|:----|
| ReadonlyPartitions | list of ints | Specifies the stream partitions to set the readonly flag for. If not set, all partitions will be changed. | |
| Readonly | bool | Defines if the partitions should be set to readonly or readwrite. | false |

`SetStreamReadonly` returns/throws an error if the operation fails,
specifically `ErrNoSuchPartition` if the stream or partition(s) do not exist.

[Implementation Guidance](#setstreamreadonly-implementation)

### Subscribe

```go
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
	options ...SubscriptionOption) (err error)
```

`Subscribe` is used to consume streams. A subscription reads one stream
partition, identified by the stream name and partition number (0 by default).
By default, it begins reading messages from the end of the partition and blocks
for new messages.

By default, the client automatically binds to the partition's leader for a
subscribe request. However, it is also possible to bind a subscribe request to
a random ISR replica, including partition followers, with an additional opt-in
flag. Like the leader, an ISR follower will only expose committed messages.
However, there may be some lag behind what is committed on the leader before
it's committed on a follower.

In the Go client example above, `Subscribe` takes four arguments:

| Argument | Type | Description | Required |
|:----|:----|:----|:----|
| context | context | A [context](https://golang.org/pkg/context/#Context) which is a Go idiom for passing things like a timeout, cancellation signal, and other values across API boundaries. For Liftbridge, this is primarily used for two things: request timeouts and cancellation. Cancellation is particularly important for `Subscribe` because it's how subscriptions are closed. Messages will continue to received on a subscription until it is closed. In Go, this is done using a cancellable context. In other languages, this might be replaced by an explicit argument or other language-specific idiom (e.g.  returning an object with a `Cancel` API). Timeouts might be implemented using an explicit argument, an optional named argument, or some other idiom. | language-dependent |
| stream | string | A stream name string which is the stream to read messages from. | yes |
| handler | callback | A handler callback used to receive messages from the stream, described below. | yes |
| options | subscription options | Zero or more subscription options. These are used to pass in optional settings for the subscription. This is a common [Go pattern](https://dave.cheney.net/2014/10/17/functional-options-for-friendly-apis) for implementing extensible APIs. In other languages, this might be replaced with a builder pattern or optional named arguments. These `Subscribe` options are described below. | language-dependent |

The subscribe handler is a callback function that takes a message and an error.
If the error is not null, the subscription will be terminated and no more
messages will be received. The Go signature of the handler callback is detailed
below. In other languages, this might be a stream mechanism instead of a
callback. See [below](#messages-and-acks) for guidance on implementing
messages.

```go
// Handler is the callback invoked by Subscribe when a message is received on
// the specified stream. If err is not nil, the subscription will be terminated
// and no more messages will be received.
type Handler func(msg *Message, err error)
```

The subscription options are the equivalent of optional named arguments used to
configure a subscription. Supported options are:

| Option | Type | Description | Default |
|:----|:----|:----|:----|
| Partition | int | Specifies the stream partition to consume. | 0 |
| StartAtNewOnly | bool | Sets the subscription start position to new messages only, i.e. messages published after the subscription is created. This is the default start position. | true |
| StartAtEarliestReceived | bool | Sets the subscription start position to the earliest message received in the stream. | false |
| StartAtLatestReceived | bool | Sets the subscription start position to the last message received in the stream. | false |
| StartAtOffset | int | Sets the subscription start position to the first message with an offset greater than or equal to the given offset. | |
| StartAtTime | timestamp | Sets the subscription start position to the first message with a timestamp greater than or equal to the given time. | |
| StartAtTimeDelta | time duration | Sets the subscription start position to the first message with a timestamp greater than or equal to `now - delta`. | |
| StopAtOffset | int | Sets the subscription stop position to the given offset. The subscription ends after the message at this offset has been received. | |
| StopAtTime | timestamp | Sets the subscription stop position to the given time, which can't be in the future. | |
| StopAtLatestReceived | bool | Sets the subscription stop position to the last message received in the stream when the subscription is created. | false |
| ReadISRReplica | bool | Sets the subscription to one of a random ISR replica instead of subscribing to the partition's leader. | false |
| Resume | bool | Specifies whether a paused partition should be resumed before subscribing. | false |

These options map to the fields of `SubscribeRequest`: `stream`, `partition`,
`startPosition` (`NEW_ONLY`, `OFFSET`, `EARLIEST`, `LATEST`, or `TIMESTAMP`),
`startOffset`, `startTimestamp`, `stopPosition` (`STOP_ON_CANCEL`,
`STOP_OFFSET`, `STOP_LATEST`, or `STOP_TIMESTAMP`), `stopOffset`,
`stopTimestamp`, `readISRReplica`, and `resume`. Timestamps are in nanoseconds
since the Unix epoch. `SubscribeRequest` also has a `consumer` field, set by
consumer group members, and a `reverse` field, which reads messages from
newest to oldest. The Go client doesn't expose `reverse`.

When a subscription reaches its stop position, the server ends it and the
client reports `ErrReadonlyPartition`, the same error used when a subscriber
reaches the end of a readonly partition.

`Subscribe` consumes a single partition. To consume all partitions of a
stream, or several streams, in aggregate, use [consumer
groups](./consumer_groups.md).

`Subscribe` returns/throws an error if the operation fails, specifically
`ErrNoSuchPartition` if the specified stream or partition does not exist.

[Implementation Guidance](#subscribe-implementation)

### Publish

```go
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
	options ...MessageOption) (*Ack, error)
```

`Publish` sends a message to a partition of a Liftbridge stream. The target is
always a stream name and a partition number: the client computes the partition
(see the options below) and sends both in the `PublishRequest`. A message
consists of a value made of opaque bytes and, optionally, a key and headers,
all of which are fields of the `PublishRequest`. The server builds the stored
message from these fields; clients don't serialize messages in any other
format.

`Publish` is a synchronous operation, meaning when it returns, the message has
been successfully published. `Publish` can also be configured to block until a
message acknowledgement (ack) is returned from the cluster. This is useful for
ensuring a message has been stored and replicated, guaranteeing at-least-once
delivery. The default ack policy is `LEADER`, meaning the ack is sent once the
partition leader has stored the message. The ack is returned on the RPC the
message was published with. See [below](#messages-and-acks) for guidance on
implementing acks.

If the ack policy is not `NONE`, `Publish` will synchronously block until the
ack is received. If the ack is not received in time, an `ErrAckTimeout`
error/exception is thrown. If the ack policy is `NONE`, this returns
immediately.

`Publish` can send messages to particular stream partitions using a
`Partitioner` or an explicitly provided partition. By default, it publishes to
partition 0.

In the Go client example above, `Publish` takes four arguments:

| Argument | Type | Description | Required |
|:----|:----|:----|:----|
| context | context | A [context](https://golang.org/pkg/context/#Context) which is a Go idiom for passing things like a timeout, cancellation signal, and other values across API boundaries. For Liftbridge, this is primarily used for two things: request timeouts and cancellation. In other languages, this might be replaced by explicit arguments, optional named arguments, or other language-specific idioms. With `Publish`, the timeout is particularly important as it relates to acking. If an ack policy is set (see below) and a timeout is provided, `Publish` will block until the ack is received. If the ack is not received in time, a timeout error is returned. If no timeout is set, the client-wide ack wait time applies. If the ack policy is `NONE`, `Publish` returns as soon as the message has been sent. | language-dependent |
| stream | string | The name of the stream to publish to. | yes |
| value | bytes | The message value to publish consisting of opaque bytes. | yes |
| options | message options | Zero or more message options. These are used to pass in optional settings for the message. This is a common [Go pattern](https://dave.cheney.net/2014/10/17/functional-options-for-friendly-apis) for implementing extensible APIs. In other languages, this might be replaced with a builder pattern or optional named arguments. These `Publish` options are described below. | language-dependent |

The publish message options are the equivalent of optional named arguments used
to configure a message. Supported options are:

| Option | Type | Description | Default |
|:----|:----|:----|:----|
| CorrelationID | string | Sets the identifier used to correlate an ack with the published message. The server returns it in the `PublishResponse` and the `Ack`. Clients generate one when it isn't set, since they need it to match acks to messages on `PublishAsync`, so this generally does not need to be configured. | generated |
| AckPolicyAll | bool | Sets the ack policy of the message to `ALL`. This means the ack will be sent when the message has been stored by all partition replicas. | false |
| AckPolicyLeader | bool | Sets the ack policy of the message to `LEADER`. This means the ack will be sent when the partition leader has stored the message. This is the default ack policy if not otherwise set. | true |
| AckPolicyNone | bool | Sets the ack policy of the message to `NONE`. This means no ack will be sent. | false |
| Header | string and bytes | String and opaque bytes representing a key-value pair to set as a header on the message. This may overwrite previously set headers. Client libraries may choose to forgo this option in favor of the bulk `Headers` option below. This is a convenience for setting a single header. | |
| Headers | map of strings to bytes | Map of strings to opaque bytes representing key-value pairs to set as headers on the message. This may overwrite previously set headers. | |
| Key | bytes | Opaque bytes used for the message key. If Liftbridge has stream compaction enabled, the stream will retain only the last message for each key (if not set, the message is always retained). | |
| PartitionByKey | bool | Flag which maps the message to a stream partition based on a hash of the message key. This computes the partition number by hashing the key and modding by the number of partitions of the stream, taken from the cluster metadata. | false |
| PartitionByRoundRobin | bool | Flag which maps the message to stream partitions in a round-robin fashion. This computes the partition number by atomically incrementing a counter for the stream and modding it by the number of partitions of the stream, taken from the cluster metadata. | false |
| PartitionBy | partitioner | `Partitioner` (detailed below) which sets the strategy used to map the message to a stream partition. | |
| ToPartition | int | Sets the partition to publish the message to. If this is set, any specified `Partitioner` will not be used. | 0 |
| ExpectedOffset | int | Sets the offset the message is expected to get in the partition, for streams with optimistic concurrency control enabled. If the offset the message would get differs, the server rejects it: `Publish` returns an error, and `PublishAsync` returns a `PublishResponse` with a `PublishAsyncError` of code `INCORRECT_OFFSET`. A value of -1 skips the check. Clients should send -1 when this option isn't set, since 0 is a valid expected offset. | -1 |

`Partitioner` is an interface which implements logic for mapping a message to a
stream partition. It passes a `Metadata` object into `Partition`, which is
described later. The Go interface definition is shown below.

```go
// Partitioner is used to map a message to a stream partition.
type Partitioner interface {
	// Partition computes the partition number for a given message.
	Partition(stream string, key, value []byte, metadata *Metadata) int32
}
```

[Implementation Guidance](#publish-implementation)

### PublishAsync

```go
// PublishAsync publishes a new message to the Liftbridge stream and
// asynchronously processes the ack or error for the message.
PublishAsync(ctx context.Context, stream string, value []byte, ackHandler AckHandler, opts ...MessageOption) error
```

`PublishAsync` sends a message to a Liftbridge stream asynchronously. This is
similar to [`Publish`](#publish), but rather than waiting for the ack, it
dispatches the ack with an ack handler callback. 

If the ack policy is not `NONE`, `PublishAsync` will asynchronously dispatch
the ack when it is received. If the ack is not received in time, an
`ErrAckTimeout` error/exception is dispatched. If the ack policy is `NONE`, the
callback will not be invoked. If no ack handler is provided, any ack will be
ignored.

In the Go client example above, `PublishAsync` takes five arguments:

| Argument | Type | Description | Required |
|:----|:----|:----|:----|
| context | context | A [context](https://golang.org/pkg/context/#Context) which is a Go idiom for passing things like a timeout, cancellation signal, and other values across API boundaries. For Liftbridge, this is primarily used for two things: request timeouts and cancellation. In other languages, this might be replaced by explicit arguments, optional named arguments, or other language-specific idioms. With `PublishAsync`, the timeout is particularly important as it relates to acking. If an ack policy is set (see below) and a timeout is provided, `PublishAsync` will allow up to this much time to pass until the ack is received. If the ack is not received in time, a timeout error is returned. | language-dependent |
| stream | string | The name of the stream to publish to. | yes |
| value | bytes | The message value to publish consisting of opaque bytes. | yes |
| ackHandler | callback | A handler callback used to receive the ack for the published message, described below. | yes |
| options | message options | Zero or more message options. These are used to pass in optional settings for the message. This is a common [Go pattern](https://dave.cheney.net/2014/10/17/functional-options-for-friendly-apis) for implementing extensible APIs. In other languages, this might be replaced with a builder pattern or optional named arguments. These `PublishAsync` options are described below. | language-dependent |

The ack handler is a callback function that takes an ack and an error. If the
error is not null, this indicates the message was not successfully acked and
the corresponding ack argument will be null. The Go signature of the ack
handler callback is detailed below. In other languages, this might be a stream
mechanism instead of a callback. See [below](#messages-and-acks) for guidance
on implementing acks.

```go
// AckHandler is used to handle the results of asynchronous publishes to a
// stream. If the AckPolicy on the published message is not NONE, the handler
// will receive the ack once it's received from the cluster or an error if the
// message was not received successfully.
//
// Handlers run on the goroutine that receives acks from the broker: they must
// not block, nor publish and wait (publish from another goroutine instead).
type AckHandler func(ack *Ack, err error)
```

The `PublishAsync` message options are the equivalent of optional named
arguments used to configure a message. Supported options are the same as those
supported by [`Publish`](#publish).

[Implementation Guidance](#publishasync-implementation)

### FetchMetadata

```go
// FetchMetadata returns cluster metadata including broker and stream
// information.
func (c *client) FetchMetadata(ctx context.Context, options ...MetadataOption) (
	*Metadata, error)
```

Liftbridge provides a metadata API which clients can use to retrieve cluster
metadata including server (broker) and stream information. There are a few key
use cases for this metadata:

- The client can connect to a single seed server, fetch the cluster metadata,
  and then populate a local cache of known servers in order to allow for
  failover of subsequent RPCs. This should be handled internally by client
  libraries.
- Subscribe requests must be sent to the leader of the requested stream
  partition (or, if requested, a member of its ISR), so the client can fetch
  metadata from the cluster to determine which server to send particular
  requests to. This should be handled
  internally by client libraries.
- Stream partitioning requires knowing how many partitions exist for a stream,
  so the client can fetch metadata from the cluster to determine partitions.
  This should be handled internally by client libraries for things such as
  `PartitionByKey` and `PartitionByRoundRobin` but may be handled by users for
  more advanced use cases.

`FetchMetadata` retrieves an immutable object containing this cluster metadata.
As noted in the above use cases, most uses of this metadata is handled
internally by client libraries. Generally, `FetchMetadata` is only needed by
users in cases where the number of stream partitions is required.

The `FetchMetadataRequest` has two fields: `streams`, the names of the streams
to fetch metadata for (all streams if empty), and `groups`, the IDs of the
consumer groups to fetch metadata for. The `FetchMetadataResponse` contains:

- `brokers`: the servers the answering server can currently reach (itself
  included), with their ID, host, port, and the number of partitions each
  stores and leads. A server that is down isn't listed, although partitions
  may still name it as their leader, a replica or an ISR member until the
  cluster fails it over: a client must handle IDs it has no broker for (the
  Go client skips them, and falls back to the leader when no ISR member is
  known).
- `streamMetadata`: one `StreamMetadata` per requested stream, with the stream
  `name`, an `error` (`UNKNOWN_STREAM` if the stream doesn't exist), its
  `creationTimestamp`, and `partitions`, a map from partition number to
  `PartitionMetadata`. `PartitionMetadata` holds the partition's leader,
  replicas, ISR, high watermark, newest offset, paused and readonly flags, and
  related timestamps.
- `groupMetadata`: one `ConsumerGroupMetadata` per requested group, with its
  coordinator and epoch.

In the Go client example above, `FetchMetadata` takes two arguments:

| Argument | Type | Description | Required |
|:----|:----|:----|:----|
| context | context | A [context](https://golang.org/pkg/context/#Context) which is a Go idiom for passing things like a timeout, cancellation signal, and other values across API boundaries. For Liftbridge, this is primarily used for two things: request timeouts and cancellation. In other languages, this might be replaced by explicit arguments, optional named arguments, or other language-specific idioms. | language-dependent |
| options | metadata options | Zero or more metadata options, described below. | language-dependent |

Supported metadata options are:

| Option | Type | Description | Default |
|:----|:----|:----|:----|
| Streams | list of strings | Names of the streams to fetch metadata for. If not set, metadata is fetched for all streams. | |
| ConsumerGroups | list of strings | IDs of the consumer groups to fetch metadata for. If not set, no consumer group metadata is fetched. | |

[Implementation Guidance](#fetchmetadata-implementation)

### FetchPartitionMetadata

```go
// FetchPartitionMetadata returns the metadata of the partition. This is sent to
// the partition's leader
func (c *client) FetchPartitionMetadata(ctx context.Context, stream string, partition int32) (*PartitionInfo, error)
```

Liftbridge provides a partition metadata API which can be used to retrieve
information for a partition. Most importantly, there are use cases where it is
useful to retrieve the high watermark and newest offset of the partition for
tighter control over subscriptions and published messages. A few key points to
take into account:

- The client must connect to the partition leader to fetch partition metadata.
  Only the partition leader maintains the most up-to-date version of the high
  watermark and newest offset. Thus, the request must be sent to the partition
  leader.
- The client should maintain an internal version of the metadata to know, for a
  given partition of a stream, which broker is currently the leader. It should
  be noted that the partition leader is different from the cluster's metadata
  leader.

In the Go client example above, `FetchPartitionMetadata` takes three arguments:

| Argument | Type | Description | Required |
|:----|:----|:----|:----|
| context | context | A [context](https://golang.org/pkg/context/#Context) which is a Go idiom for passing things like a timeout, cancellation signal, and other values across API boundaries. For Liftbridge, this is primarily used for two things: request timeouts and cancellation. In other languages, this might be replaced by explicit arguments, optional named arguments, or other language-specific idioms. | language-dependent |
| stream | string | Stream name | yes |
| partition | int | ID of the partition | yes |

[Implementation Guidance](#fetchpartitionmetadata-implementation)

### SetCursor

```go
// SetCursor persists a cursor position for a particular stream partition.
// This can be used to checkpoint a consumer's position in a stream to
// resume processing later.
SetCursor(ctx context.Context, id, stream string, partition int32, offset int64) error
```

`SetCursor` is used to checkpoint a consumer's position in a stream partition.
This is useful to allow consumer's to resume processing a stream while
remaining stateless by using [`FetchCursor`](#fetchcursor).

Because cursors are stored in an internal stream that is partitioned, clients
need to send this request to the appropriate partition leader. The internal
cursors stream is partitioned by cursor key. A cursor key consists of
`<cursorID>,<stream>,<partition>`. To map this key to a partition, hash it with
an IEEE CRC32 and then mod by the number of partitions in the `__cursors`
stream. This request mapping should be handled by the client implementation.

`SetCursor` throws an error/exception if the cursors stream does not exist, the
particular cursors partition does not exist, the server is not the leader for
the cursors partition, or the server failed to durably store the cursor.

In the Go client example above, `SetCursor` takes five arguments:

| Argument | Type | Description | Required |
|:----|:----|:----|:----|
| context | context | A [context](https://golang.org/pkg/context/#Context) which is a Go idiom for passing things like a timeout, cancellation signal, and other values across API boundaries. For Liftbridge, this is primarily used for two things: request timeouts and cancellation. In other languages, this might be replaced by explicit arguments, optional named arguments, or other language-specific idioms. | language-dependent |
| id | string | Unique cursor identifier | yes |
| stream | string | Name of stream cursor belongs to | yes |
| partition | int | ID of the stream partition cursor belongs to | yes |
| offset | int | Cursor offset position | yes |

[Implementation Guidance](#setcursor-implementation)

### FetchCursor

```go
// FetchCursor retrieves a cursor position for a particular stream
// partition. It returns -1 if the cursor does not exist.
FetchCursor(ctx context.Context, id, stream string, partition int32) (int64, error)
```

`FetchCursor` is used to retrieve a consumer's position in a stream partition
stored by [`SetCursor`](#setcursor).  This is useful to allow consumer's to
resume processing a stream while remaining stateless.

Because cursors are stored in an internal stream that is partitioned, clients
need to send this request to the appropriate partition leader. The internal
cursors stream is partitioned by cursor key. A cursor key consists of
`<cursorID>,<stream>,<partition>`. To map this key to a partition, hash it with
an IEEE CRC32 and then mod by the number of partitions in the `__cursors`
stream. This request mapping should be handled by the client implementation.

`FetchCursor` throws an error/exception if the cursors stream does not exist,
the particular cursors partition does not exist, the server is not the leader
for the cursors partition, or the server failed to load the cursor.

In the Go client example above, `FetchCursor` takes four arguments:

| Argument | Type | Description | Required |
|:----|:----|:----|:----|
| context | context | A [context](https://golang.org/pkg/context/#Context) which is a Go idiom for passing things like a timeout, cancellation signal, and other values across API boundaries. For Liftbridge, this is primarily used for two things: request timeouts and cancellation. In other languages, this might be replaced by explicit arguments, optional named arguments, or other language-specific idioms. | language-dependent |
| id | string | Unique cursor identifier | yes |
| stream | string | Name of stream cursor belongs to | yes |
| partition | int | ID of the stream partition cursor belongs to | yes |

[Implementation Guidance](#fetchcursor-implementation)

### Close

```go
// Close the client connection.
func Close() error
```

`Close` simply releases all resources associated with the client, namely all
gRPC connections to the server. There might be multiple connections since a
client might have connections to multiple servers in a cluster and/or
connection pooling. `Close` takes no arguments and returns/throws an error if
the operation fails.

[Implementation Guidance](#close-implementation)

## Client Implementation

Below is implementation guidance for the client interface described above. Like
the interface, specific implementation details may differ depending on the
programming language.

### Messages and Acks

It's recommended to not expose transport and protocol details to users in
client library implementations. Currently, Liftbridge relies on gRPC and
Protocol Buffers, but it's possible that this could change in the future. These
should be considered implementation details. Thus, it's recommended to provide
wrapping types around `Message`, `Ack`, `AckPolicy`, and any other API objects.
Implementations should handle converting protobufs into these wrappers.

A `Message` received on a subscription has these fields: `offset`, `key`,
`value`, `timestamp` (when the server received the message, in nanoseconds
since the Unix epoch), `stream`, `partition`, and `headers`. An `Ack` has
`stream`, `partition`, and `offset` (where the message was committed),
`correlationId` (the value from the `PublishRequest`), `ackPolicy`,
`receptionTimestamp`, `commitTimestamp`, and `ackError`. Neither carries any
routing information other than the stream name and partition number.

`ackError` is set when the partition refused the message, for example because
its expected offset was incorrect or it was too large. The server doesn't hand
such an ack to the client as a success: `Publish` returns a gRPC error, and
`PublishAsync` returns a `PublishResponse` with a `PublishAsyncError` (see
below).

The Go implementation of these wrappers is shown below to demonstrate:

```go
// Message received from a Liftbridge stream.
type Message struct {
	offset    int64
	key       []byte
	value     []byte
	partition int32
	timestamp time.Time
	stream    string
	headers   map[string][]byte
}

func messageFromProto(wireMsg *proto.Message) *Message {
	if wireMsg == nil {
		return nil
	}
	msg := &Message{
		offset:    wireMsg.GetOffset(),
		key:       wireMsg.GetKey(),
		value:     wireMsg.GetValue(),
		partition: wireMsg.GetPartition(),
		timestamp: time.Unix(0, wireMsg.GetTimestamp()),
		stream:    wireMsg.GetStream(),
		headers:   wireMsg.GetHeaders(),
	}
	return msg
}

// Offset is a monotonic message sequence in the stream partition.
func (m *Message) Offset() int64 {
	return m.offset
}

// Key is an optional label set on a Message, useful for partitioning and
// stream compaction.
func (m *Message) Key() []byte {
	return m.key
}

// Value is the Message payload.
func (m *Message) Value() []byte {
	return m.value
}

// Timestamp is the time the Message was received by the server.
func (m *Message) Timestamp() time.Time {
	return m.timestamp
}

// Headers is a set of key-value pairs.
func (m *Message) Headers() map[string][]byte {
	headers := make(map[string][]byte, len(m.headers))
	for key, value := range m.headers {
		headers[key] = value
	}
	return headers
}

// Stream the Message was received on.
func (m *Message) Stream() string {
	return m.stream
}

// Partition the Message was received on.
func (m *Message) Partition() int32 {
	return m.partition
}

// AckPolicy controls the behavior of message acknowledgements.
type AckPolicy int32

func (a AckPolicy) toProto() proto.AckPolicy {
	return proto.AckPolicy(a)
}

// Ack represents an acknowledgement that a message was committed to a stream
// partition.
type Ack struct {
	stream             string
	partition          int32
	offset             int64
	correlationID      string
	ackPolicy          AckPolicy
	receptionTimestamp time.Time
	commitTimestamp    time.Time
}

func ackFromProto(wireAck *proto.Ack) *Ack {
	if wireAck == nil {
		return nil
	}
	ack := &Ack{
		stream:             wireAck.GetStream(),
		partition:          wireAck.GetPartition(),
		offset:             wireAck.GetOffset(),
		correlationID:      wireAck.GetCorrelationId(),
		ackPolicy:          AckPolicy(wireAck.GetAckPolicy()),
		receptionTimestamp: time.Unix(0, wireAck.GetReceptionTimestamp()),
		commitTimestamp:    time.Unix(0, wireAck.GetCommitTimestamp()),
	}
	return ack
}

// Stream the Message was received on.
func (a *Ack) Stream() string {
	return a.stream
}

// Partition is the stream partition the message was committed to.
func (a *Ack) Partition() int32 {
	return a.partition
}

// Offset is the partition offset the message was committed to.
func (a *Ack) Offset() int64 {
	return a.offset
}

// CorrelationID is the user-supplied value from the message.
func (a *Ack) CorrelationID() string {
	return a.correlationID
}

// AckPolicy sent on the message.
func (a *Ack) AckPolicy() AckPolicy {
	return a.ackPolicy
}

// ReceptionTimestamp is the timestamp the message was received by the server.
func (a *Ack) ReceptionTimestamp() time.Time {
	return a.receptionTimestamp
}

// CommitTimestamp is the timestamp the message was committed.
func (a *Ack) CommitTimestamp() time.Time {
	return a.commitTimestamp
}
```

With [`PublishAsync`](#publishasync), the server can also send back `PublishResponse` messages
containing a `PublishAsyncError` in the event of a failed publish. Similar to
`Ack`, client implementations should wrap this error object before exposing it
to the user. An example of this is shown in the Go implementation
`asyncErrorFromProto` below.

```go
func asyncErrorFromProto(asyncError *proto.PublishAsyncError) error {
	if asyncError == nil {
		return nil
	}
	switch asyncError.Code {
	case proto.PublishAsyncError_NOT_FOUND:
		return ErrNoSuchPartition
	case proto.PublishAsyncError_READONLY:
		return ErrReadonlyPartition
	default:
		return errors.New(asyncError.Message)
	}
}
```

### RPCs

While Liftbridge has a concept of a metadata leader, or controller, which is
responsible for handling updates to cluster metadata, most RPCs can be made to
any server in the cluster. Metadata RPCs will be automatically forwarded to the
metadata leader in the cluster. `Publish` and `PublishAsync` can also be sent
to any server: the server forwards each message to the leader of the stream
partition named in the request and returns the ack on the same RPC. A client
doesn't need to know the partition leader to publish.

The exceptions are `Subscribe`, which must be sent to the leader of the
partition being subscribed to (or to a member of its ISR, if the client opts
in), and `SetCursor`, `FetchCursor`, and `FetchPartitionMetadata`, which must
be sent to the leader of a particular partition, as described below.

With this in mind, we recommend implementing a reusable method for making
resilient RPCs by retrying requests on certain failures and cycling through
known servers. It's important to be mindful of which errors are retried for
idempotency reasons. This resilient RPC method can be used for RPCs such as:

- `CreateStream`
- `DeleteStream`
- `PauseStream`
- `SetStreamReadonly`
- `FetchMetadata`

The Go implementation of this, called `doResilientRPC`, is shown below. It
takes an RPC closure and retries on gRPC `Unavailable` errors, choosing a
server each time from the [connections](#connections) the client holds. By
default the server is chosen at random; client options select the server with
the lowest measured latency or the fewest partitions instead. The set of
servers comes from the internally managed [metadata
object](#fetchmetadata-implementation).

```go
// doResilientRPC executes the given RPC and performs retries if it fails due
// to the broker being unavailable, cycling through the known broker list.
func (c *client) doResilientRPC(ctx context.Context, rpc func(client proto.APIClient) error) (err error) {
	var client proto.APIClient

	for i := 0; i < 10; i++ {
		client, err = c.brokers.ChooseBroker(c.opts.ServerSelection)
		if err != nil {
			return
		}
		if err = rpc(client); status.Code(err) == codes.Unavailable {
			sleepContext(ctx, 50*time.Millisecond)
			continue
		}
		break
	}
	return
}
```

Additionally, RPCs such as `SetCursor`, `FetchCursor`, and
`FetchPartitionMetadata` cannot be sent to any random server but, rather, need
to be sent to leaders of particular partitions. Thus, it's also useful to
implement a variant of `doResilientRPC` for sending RPCs to partition leaders
in a fault-tolerant fashion. The Go implementation of this is called
`doResilientLeaderRPC` and is shown below. It looks up the leader of the given
stream partition in the cached metadata and, if the RPC fails with
`Unavailable` or `FailedPrecondition` (the server is no longer the leader),
refreshes the metadata and retries.

```go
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
```

`getAPIClientForPartition` is a helper which returns the API client for the
leader of the given partition, or for a random ISR member if the last argument
is true.

### Connections

A client might have connections to several servers in a Liftbridge cluster.
The Go client keeps one gRPC connection per known server and reuses it for all
RPCs to that server, including long-lived `Subscribe` streams. Each connection
also carries one long-lived `PublishAsync` stream and has a background
goroutine that receives the responses on it and dispatches acks (see the
[`PublishAsync` implementation](#publishasync-implementation)). When the
client refreshes its metadata, it opens connections to new servers and closes
connections to servers that have left the cluster.

The Go client's `MaxConnsPerBroker` and `KeepAliveTime` options, which
controlled an earlier connection pool, are deprecated and have no effect.
Client libraries may still pool connections if it suits their language or
gRPC library. If so, a pool is generally scoped to a server, so a client will
typically have a map of server addresses to connection pools.

### CreateStream Implementation

The `CreateStream` implementation simply constructs a gRPC request and executes
it using the [resilient RPC method](#rpcs) described above. If the
`AlreadyExists` gRPC error is returned, an `ErrStreamExists` error/exception is
thrown. An `InvalidArgument` gRPC error means the stream name isn't valid (see
[CreateStream](#createstream)). Otherwise, any other error/exception is thrown
if the operation failed.

A `CreateStreamRequest` has the stream `name`, the `replicationFactor`, and the
number of `partitions`. A replication factor of -1 asks the server to replicate
the stream to every server in the cluster. A partition count of 0 creates a
stream with a single partition.

Also, clients can set custom configurations for the stream to be created. The
exhaustive list of supported stream configurations are:

```plaintext
RetentionMaxBytes
RetentionMaxMessages
RetentionMaxAge
CleanerInterval
SegmentMaxBytes
SegmentMaxAge
CompactEnabled
CompactMaxGoroutines
AutoPauseTime
AutoPauseDisableIfSubscribers
MinIsr
OptimisticConcurrencyControl
Encryption
```

The request fields for durations (`retentionMaxAge`, `cleanerInterval`,
`segmentMaxAge`, and `autoPauseTime`) are in milliseconds.

Refer to [Stream Configuration](configuration.md#streams-configuration-settings)
for more details. Note that these settings are optional. If not provided, the
default configurations of the broker will be used instead. 

In order to differentiate between custom configuration specified by the user
and the server's default configuration, we use 3 custom `NullableType` wrappers
in setting options for the `CreateStreamRequest`. These custom types are:

```proto
message NullableInt64 {
    int64 value = 1; 
}

message NullableInt32 {
    int32 value = 1; 
}

message NullableBool {
    bool value = 1; 
}

```

Note: if `CompactMaxGoroutines` is configured, you have to make sure manually
that `CompactEnabled` is also set. The reason is that if this is not enabled
explicitly, the servier will use the default configuration and that may be to
disable compaction on the service side, which renders `CompactMaxGoroutines` to
be unused.

Note: if `OptimisticConcurrencyControl` is configured, you should to make sure
that at least one `AckPolicy` is set. A `PublishRequest` with `AckPolicy` is set to `AckPolicy_NONE`
will be rejected explicity by the server.

Note: if `Encryption` is configured, you should make sure that the environment variable `LIFTBRIDGE_ENCRYPTION_KEY` is set on the servers. This is the master key that will be used to wrap data key. See [Server-Side Encryption](concepts.md#server-side-encryption). The value should be a valid 128-bit or 256-bit AES key.

```go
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
```

`StreamOptions.newRequest` creates a `CreateStreamRequest` protobuf and applies
the specified options to it.

### DeleteStream Implementation

The `DeleteStream` implementation simply constructs a gRPC request and executes
it using the [resilient RPC method](#rpcs) described above. If the
`NotFound` gRPC error is returned, an `ErrNoSuchStream` error/exception is
thrown. Otherwise, any other error/exception is thrown if the operation failed.

```go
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
```

### PauseStream Implementation

The `PauseStream` implementation simply constructs a gRPC request and executes
it using the [resilient RPC method](#rpcs) described above. If the `NotFound`
gRPC error is returned, an `ErrNoSuchPartition` error/exception is thrown.
Otherwise, any other error/exception is thrown if the operation failed.

```go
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
```

### SetStreamReadonly Implementation

The `SetStreamReadonly` implementation simply constructs a gRPC request and
executes it using the [resilient RPC method](#rpcs) described above. If the
`NotFound` gRPC error is returned, an `ErrNoSuchPartition` error/exception is
thrown.  Otherwise, any other error/exception is thrown if the operation
failed.

```go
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
```

### Subscribe Implementation

`Subscribe` works by making a gRPC request which returns a stream that sends
back messages on a partition. As such, there are essentially two main
implementation components: making the subscribe request and starting a
dispatcher which asynchronously sends messages received on the gRPC stream to
the user, either using a callback or some other message-passing mechanism. The
Go implementation of this is shown below:

```go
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

	go c.dispatchStream(ctx, streamName, stream, *opts, handler)
	return nil
}
```

The `Subscribe` RPC can be sent to either the leader or a random ISR replica of
the partition the client wants to subscribe to. By default, it should subscribe
to the leader. A `ReadISRReplica` option must be enabled on the subscribe
request in order to subscribe to an ISR replica.

Whether subscribing to the leader (by default) or a random ISR replica, the
address should be determined by [fetching the metadata](#fetchmetadata) from
the cluster. This metadata can (and should) be cached in the client. It's
recommended `Subscribe` reuse the client's [connections](#connections), since
each `Subscribe` call involves a long-lived gRPC stream to a possibly different
server.

When the subscription stream is created, the server sends an empty message to
indicate the subscription was successfully created. Otherwise, an error is sent
on the stream if the subscribe failed. This handshake message must be handled
and should not be exposed to the user. A gRPC `FailedPrecondition` error
indicates the server is not the partition leader, perhaps because the leader
has since changed. In this case, the client should refresh the metadata and
retry. It's recommended retries also wait a bit, e.g. between 10 and 500 ms,
ideally with some jitter. A gRPC `NotFound` error is returned if the requested
partition does not exist. A `ResourceExhausted` error means there is nothing to
read: the partition is readonly and fully read, or the stop position can't be
reached, e.g. `STOP_LATEST` on an empty partition. The Go client reports it as
`ErrReadonlyPartition`.

After the subscription is created and the server has returned a gRPC stream for
the client to receive messages on, `Subscribe` should start an asynchronous
thread, coroutine, or equivalent to send messages to the user. For example,
this might invoke a callback or place messages in a buffer. Alternatively,
`Subscribe` may be blocking, in which case it simply yields a stream of
messages to the user in a synchronous manner. There are a few important pieces
of behavior to point out with the dispatching component:

- If an error is received on the gRPC stream, it should be propagated to the
  user. This should signal that the subscription is terminated and no more
  messages are to be received. The Go client maps `NotFound` to
  `ErrStreamDeleted` (the stream was deleted), `FailedPrecondition` to
  `ErrPartitionPaused` (the partition was paused), and `ResourceExhausted` to
  `ErrReadonlyPartition` (the end of a readonly partition or the stop position
  was reached).
- If an error indicating a transient network issue occurs, e.g. a gRPC
  `Unavailable` error, the client may opt to resubscribe to the partition
  starting after the last received offset. It's recommended to provide a
  configuration, `ResubscribeWaitTime`, which is the amount of time to attempt
  to re-establish a subscription after being disconnected. A suggested default
  for this is 30 seconds. It's recommended to have some wait time with jitter
  between resubscribe attempts, growing when a new subscription breaks again
  right away (the Go client waits 100ms, doubling up to 5s, when a stream
  broke within a second of starting). A stream ended with `Canceled` while
  the user's context is still live (its connection was closed under it) is
  resubscribed the same way. After the user cancels or closes, nothing is
  reported. This resubscribe logic implies `Subscribe` is
  tracking the last received offset from the partition in order to know where
  to start a resubscribe from. Note that the internal resubscribe logic is
  purely best effort and, at the moment, it's up to users to track their
  position in the stream if needed.
- When a subscription is closed, either explicitly or due to an error, any
  resources tied to it, such as a pooled connection, should be released.

### Publish Implementation

`Publish` originally used the `Publish` RPC endpoint. This endpoint will be
deprecated in a future version of Liftbridge. Instead, `Publish` should rely on
the `PublishAsync` streaming endpoint and wrap it with synchronous logic. Refer
to the [`PublishAsync` implementation](#publishasync-implementation) for
guidance on implementing the asynchronous component. The remainder of this
builds on that implementation.

`Publish` relies on a private `publishAsync` helper function by synchronously
waiting for the dispatched ack. If the ack policy is `NONE`, the message is
published while ignoring the ack. Otherwise, `Publish` waits for the ack or
error dispatched by `publishAsync`. The Go implementation of this is shown
below. Refer to the [`PublishAsync` implementation](#publishasync-implementation)
for the implementation of `publishAsync`.

```go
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
```

### PublishAsync Implementation

The `PublishAsync` RPC endpoint is a bidirectional streaming API. This means
both the client can continually send new messages to the server and the server
can continually send responses back to the client. Each `PublishRequest` names
the stream and partition to publish to, and the server answers on the same
stream with a `PublishResponse`, which contains the `Ack`, or a
`PublishAsyncError` if the publish failed, e.g. because the partition published
to does not exist. The server sends no response for a message whose ack policy
is `NONE` unless the publish fails. Every `PublishResponse` carries the
`correlationId` of the `PublishRequest` it answers, which is how the client
matches responses to messages.

Since any server accepts a publish for any partition, the client can choose
which server to send a message to. The Go client opens a `PublishAsync` stream
on its connection to each known server (see [Connections](#connections)) and
picks the server for a message by consistent hashing over the stream name and
partition number. All messages for a given partition then go over the same
stream, in the order they were sent, and the load of different partitions is
spread across the cluster. The Go implementation of this lookup is shown below.

```go
// GetGrpcClient returns a grpcClient based on a stream name and a partition.
func (b *brokers) GetGrpcClient(stream string, partition int32) (*grpcClient, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	key := brokerHashringKey(stream, partition)
	addr, ok := b.ring.GetNode(key)
	if !ok {
		return nil, errors.New("no brokers")
	}

	broker, ok := b.brokersMap[addr]
	if !ok {
		return nil, fmt.Errorf("broker not found: %v", addr)
	}

	return broker.grpcClient, nil
}

func brokerHashringKey(stream string, partition int32) string {
	return fmt.Sprintf("%s:%d", stream, partition)
}
```

gRPC client streams don't allow concurrent sends, so the Go client serializes
the sends on each `PublishAsync` stream:

```go
// Send sends a publish request on the PublishAsync stream. gRPC client streams
// don't support concurrent SendMsg calls, and concurrent publishes share the
// stream, so sends are serialized; waiting for another send ends with ctx
// (a send in progress can't be interrupted).
func (g *grpcClient) Send(ctx context.Context, req *proto.PublishRequest) error {
	select {
	case g.sendSlot <- struct{}{}:
	default:
		// Another send is in progress: wait for it, or for ctx.
		select {
		case g.sendSlot <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	defer func() { <-g.sendSlot }()
	return g.AsyncClient().Send(req)
}
```

A background goroutine per stream receives the responses from the server and
dispatches them. Since the `PublishAsync` RPC is a long-lived streaming
endpoint, it's possible for the connection to be disrupted, such as in the
case of a server failure. Therefore, it's important that this stream be
re-established in the event of a disconnection. Note that there are two
different threads of execution which use the `PublishAsync` stream
concurrently, one for publishing messages and one for receiving acks. To
simplify the reconnect logic, we recommend handling the reconnect only on the
ack dispatch side. This also has the added benefit of avoiding duplicate
deliveries in the event of a disconnect during publish. Thus, it's up to end
users to implement retries around publish in order to handle these types of
transient failures. The Go implementation of `dispatchAcks` is shown below. On
an `Unavailable` error, it redials the server and opens a new `PublishAsync`
stream.

```go
func (b *broker) dispatchAcks(ackReceived ackReceivedFunc) {
	stream := b.grpcClient.AsyncClient()
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			return
		}
		if err != nil {
			// Check if the broker connection has been closed.
			select {
			case <-b.closed:
				return
			default:
			}
			if status.Code(err) == codes.Unavailable {
				// Attempt to reconnect.
				if err := b.reconnect(); err == nil {
					stream = b.grpcClient.AsyncClient()
					continue
				}
			}
			return
		}
		ackReceived(resp)
	}
}
```

The client also maintains a mapping of correlation ID to `ackContext`, which is
a struct used to store a timer and ack handler for a given message. When a
response is received from the server, `ackReceived` removes the `ackContext`
for its correlation ID from the map and invokes the handler callback. The
timer is used to implement an ack timeout, which similarly invokes the handler
callback but with an error instead of the ack.

```go
// ackContext tracks state for an in-flight message expecting an ack.
type ackContext struct {
	handler AckHandler
	timer   *time.Timer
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
	if ctx != nil && ctx.handler != nil {
		ctx.handler(ackFromProto(resp.Ack), asyncErrorFromProto(resp.AsyncError))
	}
}
```

So far, we have covered how the `PublishAsync` streams are managed and how
acks are dispatched. Now we will look at the actual publish implementation.
Both [`Publish`](#publish-implementation) and `PublishAsync` rely on a private
`publishAsync` helper function.

```go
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
```

This `publishAsync` helper function handles assigning a correlation ID to the
message options (if one is not specified) and constructs a `PublishRequest` for
sending to the server. It then picks the `PublishAsync` stream for the
message's stream and partition, sets up the `ackContext`, and sends the
`PublishRequest` on that stream. There is a client option for configuring a
global ack timeout for publishes called `AckWaitTime`. This can be overridden
on individual publishes. In the Go implementation, shown below, this is done
via the `Context` deadline.

```go
func (c *client) publishAsync(ctx context.Context, streamName string, value []byte,
	ackHandler AckHandler, opts *MessageOptions) error {

	if opts.CorrelationID == "" {
		opts.CorrelationID = newID()
	}

	req, err := c.newPublishRequest(ctx, streamName, value, opts)
	if err != nil {
		return err
	}

	grpcClient, err := c.brokers.GetGrpcClient(streamName, req.Partition)
	if err != nil {
		return fmt.Errorf("broker for stream: %w", err)
	}
	if ackHandler != nil {
		c.mu.Lock()
		// Setup ack timeout.
		var (
			timeout      = c.opts.AckWaitTime
			deadline, ok = ctx.Deadline()
		)
		if ok {
			timeout = time.Until(deadline)
		}
		ack := &ackContext{
			handler: ackHandler,
			timer: time.AfterFunc(timeout, func() {
				ackCtx := c.removeAckContext(req.CorrelationId)
				// Ack was processed before timeout finished.
				if ackCtx == nil {
					return
				}
				if ackCtx.handler != nil {
					ackCtx.handler(nil, ErrAckTimeout)
				}
			}),
		}
		c.ackContexts[req.CorrelationId] = ack
		c.mu.Unlock()
	}

	for i := 0; i < 5; i++ {
		if e := grpcClient.Send(ctx, req); e != nil {
			err = e
			if e == io.EOF {
				// We were disconnected, so attempt to use the reconnected
				// stream (the dispatchAcks goroutine will attempt to
				// reconnect).
				sleepContext(ctx, 50*time.Millisecond)
				continue
			}
			if status.Code(e) == codes.FailedPrecondition {
				e = ErrReadonlyPartition
			}
			c.removeAckContext(req.CorrelationId)
			return e
		}
		return nil
	}

	return err
}
```

In this code, `newID` returns a unique string, and `sleepContext` sleeps for
the given duration or until the context is done.

`newPublishRequest` determines which stream partition to publish to using the
`partition` helper and then constructs the `PublishRequest`.

```go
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
```

The partition to publish to is determined in the following way:

1. If a partition is explicitly provided using the `ToPartition` message
   option, use it.
2. If a `Partitioner` is provided, use it to compute the partition.
3. If neither of the above apply, use partition 0 (the default partition).

#### Partitioner Implementation

Clients should provide at least two `Partitioner` implementations as described
above: `PartitionByKey` and `PartitionByRoundRobin`. `PartitionByKey` should
partition messages based on a hash of the message key. `PartitionByRoundRobin`
should partition messages in a round-robin fashion, i.e. cycling through the
partitions. Both need the number of partitions of the stream, which comes from
the cluster metadata. The Go implementations of these are shown below:

```go
var hasher = crc32.ChecksumIEEE

// keyPartitioner is an implementation of Partitioner which partitions messages
// based on a hash of the key.
type keyPartitioner struct{}

// Partition computes the partition number for a given message by hashing the
// key and modding by the number of stream partitions.
func (k *keyPartitioner) Partition(stream string, key, value []byte, metadata *Metadata) int32 {
	if key == nil {
		key = []byte("")
	}

	partitions := metadata.PartitionCountForStream(stream)
	if partitions == 0 {
		return 0
	}

	return int32(hasher(key) % uint32(partitions))
}

type streamCounter struct {
	sync.Mutex
	count int32
}

// roundRobinPartitioner is an implementation of Partitioner which partitions
// messages in a round-robin fashion.
type roundRobinPartitioner struct {
	sync.Mutex
	streamCounterMap map[string]*streamCounter
}

func newRoundRobinPartitioner() Partitioner {
	return &roundRobinPartitioner{
		streamCounterMap: make(map[string]*streamCounter),
	}
}

// Partition computes the partition number for a given message in a round-robin
// fashion by atomically incrementing a counter for the message stream and
// modding by the number of stream partitions.
func (r *roundRobinPartitioner) Partition(stream string, key, value []byte, metadata *Metadata) int32 {
	partitions := metadata.PartitionCountForStream(stream)
	if partitions == 0 {
		return 0
	}
	r.Lock()
	counter, ok := r.streamCounterMap[stream]
	if !ok {
		counter = new(streamCounter)
		r.streamCounterMap[stream] = counter
	}
	r.Unlock()
	counter.Lock()
	count := counter.count
	counter.count++
	counter.Unlock()
	return count % partitions
}
```

### FetchMetadata Implementation

`FetchMetadata` should return an immutable object which exposes cluster
metadata. This object is passed in to `Partitioner` implementations, but users
can also use it to retrieve stream and server information. Below are the
function signatures for the Go implementation of this object. This may vary
between language implementations.

```go
// LastUpdated returns the time when this metadata was last updated from the
// server.
func (m *Metadata) LastUpdated() time.Time {}

// Brokers returns a list of the cluster nodes.
func (m *Metadata) Brokers() []*BrokerInfo {}

// Broker returns the broker for the given id or nil if it doesn't exist.
func (m *Metadata) Broker(id string) *BrokerInfo {}

// Addrs returns the list of known broker addresses.
func (m *Metadata) Addrs() []string {}

// GetStream returns the given stream or nil if unknown.
func (m *Metadata) GetStream(name string) *StreamInfo {}

// Streams returns the list of known streams.
func (m *Metadata) Streams() []*StreamInfo {}

// PartitionCountForStream returns the number of partitions for the given
// stream.
func (m *Metadata) PartitionCountForStream(stream string) int32 {}

// GetConsumerGroup returns the consumer group for the given id or nil if it
// doesn't exist.
func (m *Metadata) GetConsumerGroup(id string) *ConsumerGroupInfo {}
```

`BrokerInfo` is an immutable object containing server information like ID,
host, and port. `StreamInfo` is an immutable object containing stream
information: the name, the creation time, and the partitions, keyed by
partition number. `PartitionInfo` contains the partition's ID, leader,
replicas, ISR, high watermark, newest offset, and paused and readonly flags.

To simplify client logic, we recommend building an internal abstraction for
dealing with metadata. This internal API should include logic for fetching
metadata from the cluster using the [resilient RPC method](#rpcs) described
above, converting it into the immutable metadata object, and caching it. It
should also provide helper methods for retrieving server addresses (all
addresses, which helps simplify logic for resilient RPCs, and the address for
the leader of a given stream partition, which helps simplify logic for
`Subscribe`). Streams are keyed by name, and partitions by number.

With this internal metadata abstraction, the implementation of `FetchMetadata`
should be trivial, as shown in the Go implementation below. In this case, the
logic of making the metadata RPC and converting it into an immutable metadata
object is handled by the `update` function. The metadata options restrict the
request to the given streams and consumer groups.

```go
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
```

While metadata should be cached internally to minimize RPCs, the public
`FetchMetadata` should always force a refresh by going to the server.
Implementations may choose to provide an option for using the cached metadata.
Internally, calls such as `Subscribe` should attempt to use the cached metadata
and refresh it if it appears to be stale, e.g. because the server is no longer
the partition leader. It may also be prudent for clients to periodically
refresh metadata irrespective of these types of errors, perhaps with a
configurable interval. However, the Go client does not currently implement
this.

### FetchPartitionMetadata Implementation

`FetchPartitionMetadata` should return an immutable object which exposes
partition metadata. The `FetchPartitionMetadataRequest` names the `stream` and
`partition` number, and the response contains a `PartitionMetadata` (described
under [FetchMetadata](#fetchmetadata)).

*NOTE*: *It is important to keep in mind that the
`FetchPartitionMetadataRequest` should be sent only to the partition leader. It
is the job of the client to figure out which broker is currently the partition
leader. `Metadata` can be used to figure out which broker is currently the
leader of the requested partition*. In Go, this is implemented using a variant
of the [resilient RPC method](#rpcs) described above.

The object contains information of the partition, notably the high watermark
and newest offset, which is necessary in case the client wants tighter control
over the subscription/publication of messages.

### SetCursor Implementation

The `SetCursor` implementation simply constructs a gRPC request and
executes it using the [resilient leader RPC method](#rpcs) described above.
This requires mapping the cursor to a partition in the internal `__cursors`
stream. A cursor is mapped to a partition using its key. The cursor key
consists of `<cursorID>,<stream>,<partition>`. This key is then hashed using
IEEE CRC32 and modded by the number of partitions in the `__cursors` stream.
The Go implementation of this is shown below.

```go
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
```

### FetchCursor Implementation

The `FetchCursor` implementation simply constructs a gRPC request and
executes it using the [resilient leader RPC method](#rpcs) described above.
This requires mapping the cursor to a partition in the internal `__cursors`
stream. A cursor is mapped to a partition using its key. The cursor key
consists of `<cursorID>,<stream>,<partition>`. This key is then hashed using
IEEE CRC32 and modded by the number of partitions in the `__cursors` stream.
The Go implementation of this is shown below.

```go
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
```

The `getCursorKey` and `getCursorsPartition` helper implementations are shown
[above](#setcursor-implementation).

### Close Implementation

`Close` should be an idempotent operation which closes any gRPC connections
(and connection pools, if any) associated with the client. The Go
implementation of this is shown below:

```go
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
```

Don't hold a lock that ack delivery needs while waiting for the ack
goroutines to stop: an ack arriving during `Close` would deadlock it. For the
same reason, a broker's close shouldn't wait for its own ack goroutine when
`Close` is called from an ack handler.
