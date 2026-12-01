# Liftbridge Go client [![Go Reference](https://pkg.go.dev/badge/github.com/liftbridge-io/liftbridge/client/v3.svg)](https://pkg.go.dev/github.com/liftbridge-io/liftbridge/client/v3)

Go client for [Liftbridge](https://github.com/liftbridge-io/liftbridge), the
open source streaming and pipeline engine: durable, replicated streams in a
single binary.

This directory is its own Go module, `github.com/liftbridge-io/liftbridge/client/v3`,
so using the client doesn't pull in the server's dependencies. It also holds
the generated Go code for the gRPC API (`client/api`, package `proto`), from
[`api/api.proto`](https://github.com/liftbridge-io/liftbridge/blob/master/api/api.proto), for programs that talk to the API
directly.

## Versions

- **v3** (this module): API v3, for Liftbridge servers where NATS is internal.
  Streams are identified by name only. It will be tagged (`client/v3.x.y`)
  with the next Liftbridge release; until then use `@master`.
- **v2 and earlier**: [go-liftbridge](https://github.com/liftbridge-io/go-liftbridge)
  (fixes on its `release-v2` branch). A v3 server still serves v2 clients for
  everything v3 kept.

### Moving from go-liftbridge v2

- Import `github.com/liftbridge-io/liftbridge/client/v3` instead of
  `github.com/liftbridge-io/go-liftbridge/v2`, and
  `github.com/liftbridge-io/liftbridge/client/v3/api` instead of
  `github.com/liftbridge-io/liftbridge-api/v2/go`.
- `CreateStream(ctx, name, ...)` takes no subject; the `Group` option is gone.
- `PublishToSubject` and the `AckInbox` option are gone: publish with
  `Publish` or `PublishAsync`, and acks come back through them.
- `Message.Subject`, `Message.ReplySubject`, `Ack.PartitionSubject`,
  `Ack.MessageSubject`, `Ack.AckInbox` and `StreamInfo.Subject` are gone;
  `Ack.Partition` is new.
- The helpers for publishing over NATS directly (`NewMessage`,
  `UnmarshalAck`, `UnmarshalMessage`) are gone: Liftbridge doesn't expose
  NATS.
- A program uses v2 or v3, not both: they register the same protobuf types,
  and linking both panics at startup (`proto: file "api.proto" is already
  registered`). If a dependency you can't change pulls in v2,
  `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn` turns the panic into a warning;
  don't mix messages between the two.

## Installation

```
$ go get github.com/liftbridge-io/liftbridge/client/v3@master
```

## Basic Usage

```go
package main

import (
	"context"
	"fmt"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
)

func main() {
	// Create Liftbridge client.
	addrs := []string{"localhost:9292", "localhost:9293", "localhost:9294"}
	client, err := lift.Connect(addrs)
	if err != nil {
		panic(err)
	}
	defer client.Close()

	// Create a stream.
	name := "foo-stream"
	if err := client.CreateStream(context.Background(), name); err != nil {
		if err != lift.ErrStreamExists {
			panic(err)
		}
	}

	// Publish a message.
	if _, err := client.Publish(context.Background(), name, []byte("hello")); err != nil {
		panic(err)
	}

	// Subscribe to the stream starting from the beginning.
	ctx := context.Background()
	if err := client.Subscribe(ctx, name, func(msg *lift.Message, err error) {
		if err != nil {
			panic(err)
		}
		fmt.Println(msg.Offset(), string(msg.Value()))
	}, lift.StartAtEarliestReceived()); err != nil {
		panic(err)
	}

	<-ctx.Done()
}
```

### Create Stream

[Streams](https://github.com/liftbridge-io/liftbridge/blob/master/documentation/concepts.md#stream)
are durable, replicated message logs. A stream has a name, unique in the
cluster, a number of partitions and a replication factor, the number of
servers each partition is replicated to.

```go
// Create a stream replicated to all the brokers in the cluster.
// ErrStreamExists is returned if a stream with the given name already exists.
client.CreateStream(context.Background(), "my-stream", lift.MaxReplication())

// Options override the server's defaults, e.g. retention up to 128MB and
// compaction by key.
client.CreateStream(context.Background(), "my-stream",
	lift.RetentionMaxBytes(134217728), lift.CompactEnabled(true))

// Enforce optimistic concurrency control on the stream.
client.CreateStream(context.Background(), "my-stream", lift.OptimisticConcurrencyControl(true))
```

### Subscription Start/Replay Options

[Subscriptions](https://github.com/liftbridge-io/liftbridge/blob/master/documentation/concepts.md#subscription)
are how Liftbridge streams are consumed. Clients choose where to start
consuming messages from with options passed to `Subscribe`, and can read from
the partition's leader (the default) or a random ISR replica.

```go
// Subscribe starting with new messages only.
client.Subscribe(ctx, name, func(msg *lift.Message, err error) {
	fmt.Println(msg.Offset(), string(msg.Value()))
})

// Subscribe starting with the most recently published value.
client.Subscribe(ctx, name, handler, lift.StartAtLatestReceived())

// Subscribe starting with the oldest published value.
client.Subscribe(ctx, name, handler, lift.StartAtEarliestReceived())

// Subscribe starting at a specific offset.
client.Subscribe(ctx, name, handler, lift.StartAtOffset(42))

// Subscribe starting at a specific time.
client.Subscribe(ctx, name, handler, lift.StartAtTime(time.Now()))

// Subscribe starting at a specific amount of time in the past.
client.Subscribe(ctx, name, handler, lift.StartAtTimeDelta(time.Minute))

// Subscribe to a random ISR replica to spread reads off the leader.
client.Subscribe(ctx, name, handler, lift.ReadISRReplica())
```

### Publishing

`Publish` and `PublishAsync` write messages to a stream, with options for a
message key and headers and for acking behavior. The partition is the one given
with `ToPartition`, or chosen by a `Partitioner`, or partition 0.

Keys are used by Liftbridge's log compaction. When enabled, Liftbridge streams
retain only the last message for a given key.

```go
// Publish a message with a key and header set.
client.Publish(context.Background(), "foo-stream", []byte("hello"),
	lift.Key([]byte("key")),
	lift.Header("foo", []byte("bar")),
)
```

An `AckPolicy` tells the server when to send an ack. If a deadline is provided
to `Publish`, it will block up to this amount of time waiting for the ack.

```go
ctx, _ := context.WithTimeout(context.Background(), 2*time.Second)
client.Publish(ctx, "foo-stream", []byte("hello"),
	lift.AckPolicyAll(), // Wait for all stream replicas to get the message
)

ctx, _ = context.WithTimeout(context.Background(), 2*time.Second)
client.Publish(ctx, "foo-stream", []byte("hello"),
	lift.AckPolicyLeader(), // Wait for just the stream leader to get the message
)

client.Publish(context.Background(), "foo-stream", []byte("hello"),
	lift.AckPolicyNone(), // Don't send an ack
)
```

On streams with optimistic concurrency control enabled, publish with
`ExpectedOffset`: the offset the message should get if it's published
successfully. A mismatch is reported through the ack, so an `AckPolicy` is
needed. An expected offset of -1 (the default) means "the next offset", i.e.
no check.

```go
// Publish asynchronously with an expected offset.
err = client.PublishAsync(context.Background(), "foo", []byte("hello"),
	func(ack *lift.Ack, err error) {
		errorC <- err
	},
	lift.AckPolicyLeader(),
	lift.ExpectedOffset(0), // The first message
)
```

#### When a server fails

The client keeps publishing when a server goes away:
- **Rerouting:** publishes for its partitions go to the other servers until
  it's back.
- **Connections:** they reconnect on their own.
- **Keepalive:** pings (every 10s, `KeepaliveInterval`) detect a server that
  stops answering without closing its connection.
- **Server list:** refreshed every 30s (`MetadataRefreshInterval`) and when a
  known server goes down or comes back. A server that dropped off the list
  while down is used again after the next refresh.

A publish can still fail during a failure, and the caller decides whether to
retry:
- `ErrAckTimeout`: no ack arrived in time.
- `ErrBrokerUnavailable`: the server it was sent through went down before the
  ack arrived. It matches `ErrAckTimeout` with `errors.Is`. With either one
  the publish may or may not have been committed, so a retry can produce a
  duplicate. With an expected offset, a retry of a committed publish fails
  with an incorrect-offset error.
- `ErrNoBrokers`: no server could be reached in time.

While a partition's publishes move from one server to another, messages can
reach the partition leader out of order. Use an expected offset where order
matters.

```go
ack, err := client.Publish(ctx, "foo-stream", []byte("hello"), lift.AckPolicyAll())
if errors.Is(err, lift.ErrAckTimeout) {
	// Outcome unknown (no ack in time, or the server went down): retry,
	// accepting a possible duplicate.
}
```

### Partitioning

Liftbridge streams are partitioned to allow for increased parallelism. By
default, a stream consists of a single partition, but the number of
partitions can be configured when the stream is created.

```go
// Create stream with three partitions.
client.CreateStream(context.Background(), "bar-stream", lift.Partitions(3))
```

#### Publishing to Stream Partitions

By default, clients publish to partition 0; a `Partitioner` or `ToPartition`
chooses another.

```go
// Publish to partition based on message key hash.
client.Publish(context.Background(), "bar-stream", []byte("hello"),
	lift.Key([]byte("key")),
	lift.PartitionByKey(),
)

// Publish to partitions in a round-robin fashion.
client.Publish(context.Background(), "bar-stream", []byte("hello"),
	lift.Key([]byte("key")),
	lift.PartitionByRoundRobin(),
)

// Publish to a specific partition.
client.Publish(context.Background(), "bar-stream", []byte("hello"),
	lift.Key([]byte("key")),
	lift.ToPartition(1),
)
```

A custom `Partitioner` implementation can also be provided to `Publish`.

#### Subscribing to Stream Partitions

Like publishing, clients subscribe to partition 0 by default. A specific
partition can be chosen at subscribe time.

```go
// Subscribe to a specific partition.
client.Subscribe(ctx, "bar-stream", func(msg *lift.Message, err error) {
	fmt.Println(msg.Offset(), string(msg.Value()))
}, lift.Partition(1))
```
