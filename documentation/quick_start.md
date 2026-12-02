---
id: quick-start
title: Quick Start
---

There are three ways to get started running Liftbridge on your machine:
[downloading a pre-built binary](#binary), [building from source](#building-from-source),
or [running a Docker container](#docker-container). There are also several
options for running a Liftbridge cluster [described below](#running-a-liftbridge-cluster-locally).

## Binary

A pre-built Liftbridge binary can be downloaded for a specific platform from
the [releases](https://github.com/liftbridge-io/liftbridge/releases) page. Once
you have installed the binary, refer to the steps under [Building From
Source](#building-from-source) for running the server.

## Building From Source

A Liftbridge binary can be built and installed from source using
[Go](https://golang.org/doc/install) 1.27.4 or later (an older `go` downloads
it):

```shell
$ git clone https://github.com/liftbridge-io/liftbridge.git
$ cd liftbridge
$ go install .
```
*This puts the binary in `$(go env GOPATH)/bin` (or `GOBIN`), on Linux, macOS
and Windows. Run it from the clone: `go install
github.com/liftbridge-io/liftbridge@...` doesn't work, because Go refuses it for
a repository that builds against its own Go client module (`client/`), and
`@latest` resolves to a 2022 version.*

To try it without installing, run it from the clone instead:
`go run . --raft-bootstrap-seed`.

Liftbridge runs everything it needs in one process: nodes talk over NATS,
which runs inside each of them (see [Clustering](./embedded_nats.md)), so
there's nothing else to install.

Liftbridge is clustered by default and relies on Raft for coordination. This
means a cluster of three or more servers is normally run for high
availability, and Raft manages electing a leader. A single server is actually a
cluster of size 1. For safety purposes, the server cannot elect itself as
leader without using the `--raft-bootstrap-seed` flag, which will indicate to
the server to elect itself as leader. This will start a single server that can
begin handling requests. **Use this flag with caution as it should only be set
on one server when bootstrapping a cluster.**

```shell
$ liftbridge --raft-bootstrap-seed
INFO[2026-11-30 15:18:52] Liftbridge Version:        dev
INFO[2026-11-30 15:18:52] Server ID:                 TGp3prs6tvKel6ZH0k5tAy
INFO[2026-11-30 15:18:52] Namespace:                 liftbridge-default
INFO[2026-11-30 15:18:52] Default Retention Policy:  [Age: 1 week, Compact: false]
INFO[2026-11-30 15:18:52] Default Partition Pausing: disabled
INFO[2026-11-30 15:18:52] Cluster routes:            listening on 127.0.0.1:9393, seeds [], tls false
INFO[2026-11-30 15:18:52] Starting Liftbridge server on 0.0.0.0:9292...
INFO[2026-11-30 15:18:53] Server became metadata leader, performing leader promotion actions
```

Servers that form a cluster share a secret and list each other as seeds. On
the same machine, give each its own data directory, client port and route
port. Start the first one with the seeds and secret too:

```shell
$ liftbridge --raft-bootstrap-seed --clustering-secret dev-secret \
    --clustering-seeds 127.0.0.1:9393,127.0.0.1:9394
```

A seed that can connect to other servers (it has a secret) waits for one of
them to answer before it bootstraps: if one already has cluster state, the
seed lost its data and joins that cluster instead of starting a second one.
So it waits for the second server:

```shell
$ liftbridge --data-dir /tmp/liftbridge/server-2 --port 9293 --clustering-secret dev-secret \
    --clustering-listen 127.0.0.1:9394 --clustering-seeds 127.0.0.1:9393,127.0.0.1:9394
INFO[2026-11-30 15:18:55] Liftbridge Version:        dev
INFO[2026-11-30 15:18:55] Server ID:                 dyF7mU1NjVqFuV2DfR3ZTm
INFO[2026-11-30 15:18:55] Namespace:                 liftbridge-default
INFO[2026-11-30 15:18:55] Default Retention Policy:  [Age: 1 week, Compact: false]
INFO[2026-11-30 15:18:55] Default Partition Pausing: disabled
INFO[2026-11-30 15:18:55] Cluster routes:            listening on 127.0.0.1:9394, seeds [127.0.0.1:9393 127.0.0.1:9394], tls false
INFO[2026-11-30 15:18:55] Starting Liftbridge server on 0.0.0.0:9293...
```

Across machines, servers listen on a reachable address and share a secret; see
[Clustering](./embedded_nats.md).

We can also bootstrap a cluster by providing the explicit cluster configuration.
To do this, we provide the IDs of the participating peers in the cluster using the
`--raft-bootstrap-peers` flag. Raft will then handle electing a leader.

```shell
$ liftbridge --id server-2 --raft-bootstrap-peers server-2,server-3 --clustering-secret dev-secret \
    --clustering-seeds 127.0.0.1:9393,127.0.0.1:9394
```

## Docker Container

Instead of running a binary, you can run Liftbridge using a container:

```shell
$ docker run -d --name=liftbridge-main -p 9292:9292 \
    -v liftbridge-data:/tmp/liftbridge/liftbridge-default \
    ghcr.io/liftbridge-io/liftbridge:latest --raft-bootstrap-seed
```

To check the logs to see if the container started properly, run:

```shell
$ docker logs liftbridge-main
```

See the [deployment guide](./deployment.md) for more information.

## Running a Liftbridge Cluster Locally

The quickest way to get a multi-node Liftbridge cluster up and running on your
machine is with either [Docker Compose](https://docs.docker.com/compose) or
[Kind](https://kind.sigs.k8s.io) (Kubernetes in Docker). Follow the
[deployment guide](./deployment.md) for help running a cluster locally for
development or testing.
