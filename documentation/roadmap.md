---
id: roadmap
title: Product Roadmap
---

Liftbridge is becoming an open source streaming and pipeline engine: durable,
replicated streams with native pipelines and connectors, all in a single
binary, and every connector free.

This page describes the direction, not a schedule: items may change, move or
look different when they ship. To give input, [open an issue](https://github.com/liftbridge-io/liftbridge/issues/new)
or comment on an [existing one](https://github.com/liftbridge-io/liftbridge/issues).

---

## Direction

### Native pipelines

Define pipelines (inputs, processors, outputs) and run them inside Liftbridge,
next to the streams they read from, instead of running a separate connector
cluster.

### Open source connectors

Move streams to where the data is stored and analyzed, and bring data in from
other systems. Every connector is open source and free: no enterprise tier.
The first sinks are [Arc](https://github.com/basekick-labs/arc), S3 (Parquet)
and Iceberg; contributions of new ones are welcome: open an issue to propose
one.

### NATS as an internal detail

Liftbridge uses [NATS](https://nats.io) internally for cluster communication.
It will run embedded on every node, with nothing to deploy or configure
separately.

### Throughput

Leader-aware routing (clients send to the partition leader), batch-first
produce, and explicit backpressure on ingest.

### Operations

Metrics, an admin tool, and faster recovery and handoff for clusters with many
partitions.

---

## Recently Completed

### Reliability

A round of correctness work on replication, recovery and durability:

- Commit safety across leader and ISR changes; leaders that restart after a
  crash no longer continue their previous leader epoch
- Follower reconciliation by leader epoch (Kafka KIP-101/279 style)
- Partitions start correctly after snapshot-covered restarts and snapshot
  installs
- Log cleaning is safe against concurrent truncation and closing
- Commit logs survive power loss: data is made durable before whatever
  vouches for it, and new messages are flushed periodically
  (`streams.flush.interval`)
- Graceful shutdown hands off partition leadership, several partitions at a
  time
- Followers learn the high watermark as it advances (reads from replicas no
  longer lag)

See the [changelog](https://github.com/liftbridge-io/liftbridge/blob/master/CHANGELOG.md)
for the full list.

### Earlier

- [Consumer groups](./consumer_groups.md): balanced consumption, position
  tracking, automatic failover
- Authentication (mTLS) and authorization (Casbin)
- Encryption at rest (AES-256-GCM)
- Log compaction by key

---

## Contributing

Contributions are welcome, especially connectors. To work on something:

1. Check for an existing issue or open a new one
2. Comment on the issue to say you're working on it
3. Open a pull request

For questions or discussion, open an issue or join the
[Discord](https://discord.gg/nxnWfUxsdm).
