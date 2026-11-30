---
id: embedded-nats
title: Clustering
---

Liftbridge nodes talk to each other over [NATS](https://github.com/nats-io/nats-server),
which runs inside every Liftbridge process. There is no NATS server to install,
configure or connect to, and NATS isn't exposed to clients: they use the
Liftbridge API only.

Each node's internal NATS server accepts connections from its own process only
(a loopback port protected by a random per-process token). Nodes reach each
other through **routes**: each node listens for routes on
[`clustering.listen`](./configuration.md#clustering-configuration-settings) and
connects to the nodes in `clustering.seeds`. Once a node is connected to any
member, the others learn about it and connect to it too, so every pair of nodes
ends up with a direct route.

## A single node

Nothing to configure. The route listener defaults to `127.0.0.1:9393`, so a
single node exposes nothing beyond its client port:

```shell
$ liftbridge --raft-bootstrap-seed
```

## A cluster

Every node needs:

- `clustering.listen`: an address the other nodes can reach.
- `clustering.seeds`: the route addresses of the other nodes. Give every node
  the same full list; a node's own address is ignored (it may log one route
  error at startup when it dials itself). A node that isn't bootstrapping the
  cluster won't start without seeds.
- `clustering.secret`: a shared secret. It's required whenever
  `clustering.listen` isn't loopback, because anything that reaches the route
  port could otherwise join the cluster, read its traffic and take part in
  its Raft group.
- A unique `clustering.server.id`, and `clustering.raft.bootstrap.seed` on one
  node only (or `clustering.raft.bootstrap.peers` on all of them).

```yaml
clustering:
  server.id: a
  raft.bootstrap.seed: true     # on node a only
  listen: 0.0.0.0:9393
  seeds:
    - node-a:9393
    - node-b:9393
    - node-c:9393
  secret: <shared secret>
```

Behind NAT or in containers, set `clustering.advertise` to the address other
nodes should dial. In Kubernetes, use a StatefulSet with a headless service
(`publishNotReadyAddresses: true`) and list the per-pod DNS names as seeds; a
load-balanced service as a seed can route a node to itself. See `k8s/` in the
repository.

## Securing routes

The secret authenticates nodes. To also encrypt route traffic, set
`clustering.tls.cert`, `clustering.tls.key` and `clustering.tls.ca` on every
node: both ends of a route present their certificate and check the other's
against the CA. Hostnames aren't checked, since nodes learned through other
nodes are dialed by IP, so use a CA dedicated to the cluster's nodes rather
than one that also issues client certificates.

Keep the route port on a network only the cluster's nodes can reach.

## Things to know

- **Every pair of nodes needs a route.** Messages travel one hop: two nodes
  without a direct route can't exchange messages even if both reach a third.
  Nodes keep re-dialing broken routes, and a node logs a warning when a member
  of the cluster has had no route to it for a while.
- **Two clusters, one network.** Nodes only join a cluster with the same
  `clustering.namespace` and the same secret.
- **Publishing right after a leader change.** A new partition leader's
  subscription reaches the other nodes a moment after it subscribes. A node
  receiving a publish in that window waits briefly for it; if there is no
  leader at all, publishes with acks time out as before and should be retried.
- **Logging.** Set `logging.nats` for NATS's informational logs; its warnings
  and errors (route, TLS and authentication failures) are always logged.
- **Removed settings.** `nats.servers`, `nats.user`, `nats.password`,
  `nats.tls.*`, `nats.embedded.config` and the `--nats-servers` and
  `--embedded-nats-config` flags were removed. `nats.embedded` and
  `--embedded-nats` are accepted with a deprecation warning and do nothing.
  Liftbridge no longer exposes NATS, so tools that published to or captured
  from Liftbridge's NATS directly need the Liftbridge API instead.
