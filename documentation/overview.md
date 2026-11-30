---
id: overview
title: Liftbridge Overview
---

Liftbridge is a streaming and pipeline engine for [Arc](https://github.com/basekick-labs/arc)
and the lakehouse. It ingests events into durable, replicated streams and moves
them to Arc, S3, Iceberg and other destinations through native pipelines and
open source sinks. The streaming core described in these docs is what ships
today; pipelines and sinks are in development (see the [roadmap](./roadmap.md)).

Liftbridge is a single binary written in [Go](https://go.dev), as is its
canonical client, [go-liftbridge](https://github.com/liftbridge-io/go-liftbridge).
There is no ZooKeeper or other external coordination service (cluster metadata
is replicated with Raft), no JVM, and client libraries are implemented using
[gRPC](https://grpc.io).

Internally, Liftbridge uses [NATS](https://nats.io) for cluster communication.
It can run a NATS server embedded in the process (see
[Embedded NATS](./embedded_nats.md)), so a deployment has nothing else to
run.

Streams in Liftbridge are partitioned for horizontal scalability. By default,
streams have a single partition. Each partition has a leader and is replicated
to some set of followers for fault-tolerance. [Consumer groups](./consumer_groups.md)
provide means for implementing distributed, scalable, and fault-tolerant stream
processing with consumer balancing, consumer position tracking, automatic
consumer failover.
