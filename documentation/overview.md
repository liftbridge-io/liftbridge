---
id: overview
title: Liftbridge Overview
---

Liftbridge is an open source streaming and pipeline engine. It ingests events
into durable, replicated streams and moves them where they need to go through
native pipelines and connectors, every one of them open source and free. The
streaming core described in these docs is what ships today; pipelines and
connectors are in development (see the [roadmap](./roadmap.md)).

Liftbridge is a single binary written in [Go](https://go.dev), as is its
canonical client ([`client/`](https://github.com/liftbridge-io/liftbridge/tree/master/client) in the same repository).
There is no ZooKeeper or other external coordination service (cluster metadata
is replicated with Raft), no JVM, and client libraries are implemented using
[gRPC](https://grpc.io).

Internally, Liftbridge uses [NATS](https://nats.io) for cluster communication.
NATS runs inside every Liftbridge node and isn't exposed (see
[Clustering](./embedded_nats.md)), so a deployment has nothing else to run.

Streams in Liftbridge are partitioned for horizontal scalability. By default,
streams have a single partition. Each partition has a leader and is replicated
to some set of followers for fault-tolerance. [Consumer groups](./consumer_groups.md)
provide means for implementing distributed, scalable, and fault-tolerant stream
processing with consumer balancing, consumer position tracking, automatic
consumer failover.
