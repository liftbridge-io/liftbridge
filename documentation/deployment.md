---
id: deployment
title: Deployment
---

## Development / Testing

In addition to running a native binary as described in the [quick start
guide](./quick_start.md), there are three options for running a Liftbridge
cluster locally for development and testing purposes:

- [Docker](https://www.docker.com) - single-node Liftbridge cluster backed by a
  single-node NATS cluster in one container
- [Docker Compose](https://docs.docker.com/compose) - three-node Liftbridge
  cluster backed by a single-node NATS cluster in separate containers
- [Kind](https://kind.sigs.k8s.io) (Kubernetes in Docker) - three-node
  Liftbridge cluster backed by a three-node NATS cluster running inside a local
  Kubernetes cluster

### Docker

There is a [container image](https://hub.docker.com/r/liftbridge/standalone-dev)
available which runs an instance of Liftbridge and NATS inside a single Docker
container for development and testing purposes. In effect, this runs a
single-node Liftbridge cluster on your machine.

Use the following Docker commands to run the container:

```shell
$ docker pull liftbridge/standalone-dev
$ docker run -d --name=liftbridge-main -p 4222:4222 -p 9292:9292 -p 8222:8222 -p 6222:6222 liftbridge/standalone-dev
```

This will run the container which will start both the NATS and Liftbridge
servers. To check the logs to see if the container started properly, run:

```shell
$ docker logs liftbridge-main
```

When running the container, you can optionally specify the mount point with:

`--volume=/tmp/host/liftbridge:/tmp/liftbridge/liftbridge-default`

This container exposes several ports described below.

Liftbridge server exposes:
- 9292 for clients connections

NATS server exposes:
- 4222 for clients connections
- 8222 as an HTTP management port for information reporting and monitoring
- 6222 is a routing port for clustering

### Docker Compose

This will bring up three Liftbridge containers and one NATS node using Docker
Compose:

```shell
$ make compose-up
```

To tear it down, run:

```shell
$ make compose-down
```

### Kind

This will deploy a three-node Liftbridge cluster backed by a three-node NATS
cluster locally using Kind. For this you'll also need
[Skaffold](https://skaffold.dev) and [Kustomize](https://kustomize.io) in
addition to Kind.

Download them:
- [kind](https://github.com/kubernetes-sigs/kind/releases) version 0.5.1 or
  above
- [kustomize](https://github.com/kubernetes-sigs/kustomize/releases) version
  3.3.0 or above
- [skaffold](https://skaffold.dev/docs/install/) version 0.41.0 or later

To provision a local Kind cluster, run:

```shell
$ make kind-up
```

Then deploy the manifests including the NATS operator and the Liftbridge
cluster with:

```shell
$ make kind-apply
```

To export the `KUBECONFIG` environment variable and point kubectl to the right
context, run:

```shell
$ make kind-export
```

After running this, you can then use kubectl as normal to interact with the
local Kubernetes cluster.

To tear down your local environment, run:

```shell
$ make kind-down
```

## Durability

Liftbridge, like Kafka, relies on replication for durability: with
`AckPolicy_ALL`, a message is acknowledged once every in-sync replica has it,
so it survives the loss of any of them (create streams with a replication
factor of 3 or more, keep the replicas on separate failure domains, and set
`clustering.min.insync.replicas` above 1). Each server also makes its logs durable locally: a segment is
synced to disk before the next one is started, logs are synced when closed,
and new messages are flushed every `streams.flush.interval` (by default with
the high watermark checkpoint, every 5 seconds). After a power loss, a server
may lose the messages written since its last flush; the other replicas still
have the committed ones, so don't let several replicas of a partition lose
power at once.

## Shutdown

Liftbridge shuts down gracefully on `SIGTERM` (what `docker stop`, Kubernetes
and systemd send) and `SIGINT` (Ctrl-C). First, for
`clustering.shutdown.handoff.timeout` (default 5s), it hands off the leadership
of the partitions it leads to caught-up replicas, a few at a time, and leaves
the in-sync replica set of partitions it follows, so the rest of the cluster
keeps committing messages without waiting for timeouts. A partition whose
handoff already started finishes, normally within a second; if the metadata
leader is unresponsive this can take up to about 13s past the timeout. Then it stops accepting client
requests, shuts down its Raft node, closes its streams and exits with status 0,
or 1 if an error occurred while shutting down. Keep the handoff timeout below
your orchestrator's stop timeout (Docker waits 10s by default, Kubernetes
`terminationGracePeriodSeconds`, 30s by default). A second `SIGTERM` or `SIGINT` while it
is shutting down makes it exit immediately with status 1.

When running Liftbridge from a wrapper script, start it with `exec` so it
receives these signals (a shell running as PID 1 in a container doesn't forward
them). Under systemd, a shutdown that fails (exit status 1) marks the unit as
failed.

Applications embedding the server that handle signals themselves can set
`Config.DisableSignalHandling` so the server doesn't install signal handlers,
and call `Stop` themselves.
