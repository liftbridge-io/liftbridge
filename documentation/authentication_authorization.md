---
id: authentication-authorization
title: Authentication and Authorization
---

Liftbridge currently supports authentication via mutual TLS. This allows both
the client to authenticate the server and the server to authenticate clients
using certificates.

Liftbridge currently provides a simple ACL-based authorization mechanism. This feature is provided in experimental mode. Further improvements will be rolled out in future releases.

## Authentication

Authentication is currently supported using mutual TLS. There are several
parameters for TLS configuration on the server side.

```yaml
tls:
    key: server-key.pem
    cert: server-cert.pem
    client.auth.enabled: true
    client.auth.ca: ca-cert.pem
```

`client.auth.enabled` enables client authentication, and `client.auth.ca`
specifies the path on the server to the client's certificate authority. Refer
to the `tls` settings in
[Configuration](./configuration.md#configuration-settings) for more details.

With these configurations set on the server, only authenticated clients can
open connections to the server. Using `ca-cert.pem`, `client-key.pem` and
`client-cert.pem`, the client can safely open a connection to a Liftbridge
server. Example Go code to connect to a Liftbridge server using TLS is shown
below:

```golang
certPool := x509.NewCertPool()
ca, err := ioutil.ReadFile("ca-cert.pem")
if err != nil {
	panic(err)
}
certPool.AppendCertsFromPEM(ca)
certificate, err := tls.LoadX509KeyPair("client-cert.pem", "client-key.pem")
if err != nil {
	panic(err)
}
config := &tls.Config{
	ServerName:   "localhost",
	Certificates: []tls.Certificate{certificate},
	RootCAs:      certPool,
}
client, err := lift.Connect([]string{"localhost:9292"}, lift.TLSConfig(config))
```

## Authorization

*This feature is experimental. Further improvements will be provided in later releases.*

A simple ACL-based authorization mechanism is supported. It is provided thanks to [Casbin ACL models](https://github.com/casbin/casbin#examples).

Liftbridge identifies clients thanks to TLS certificates. Thus, in order to use ACL based authorization, TLS configurations for authentication must be enabled first.

See the [above section](#authentication) to properly enable authentication.

In order to define permissions for clients on specific resources, a `model.conf` file and a `policy.csv` file is required. The `model.conf` file will define the ACL based authorization models. The `policy.csv` serves as a local file-based storage for authorization policies. Currently polices are not yet synchronized or persisted automatically acrosss Liftbridge cluster. Support for this may be provided in the future.

Refer to the `tls` settings in
[Configuration](./configuration.md#configuration-settings) for more details.

Authorization requires `tls.key` and `tls.cert`, `tls.client.auth.enabled`
and `tls.client.auth.ca` (the client certificate's common name is the client
identity, so certificates must come from your CA, not any publicly trusted
one), `tls.client.authz.model` and `tls.client.authz.policy`. A server with
`tls.client.authz.enabled` and any of these missing refuses to start.

Traffic between Liftbridge nodes (routes) isn't subject to these permissions.
Protect it with `clustering.secret` (required off loopback) and optionally
route TLS, and keep the route port on a network only the cluster's nodes can
reach (see [Clustering](./embedded_nats.md)). NATS itself isn't exposed to
clients.

An example of configuration on server side for authorization

```yaml
tls:
  key: ./configs/certs/server/server-key.pem
  cert: ./configs/certs/server/server-cert.pem
  client.auth.enabled: true
  client.auth.ca: ./configs/certs/ca-cert.pem
  client.authz.enabled: true
  client.authz.model: ./configs/authz/model.conf
  client.authz.policy: ./configs/authz/policy.csv

```

Inside `model.conf`, an ACL based models should be defined, as

```conf
[request_definition]
r = sub, obj, act

[policy_definition]
p = sub, obj, act

[policy_effect]
e = some(where (p.eft == allow))

[matchers]
m = r.sub == p.sub && r.obj == p.obj && r.act == p.act

```

And `policy.csv` should declare authorization policies to be applied

```csv
p, client1, *, FetchMetadata
p, client1, foo, CreateStream
p, client1, foo, DeleteStream
p, client1, foo, PauseStream
p, client1, foo, Subscribe
p, client1, foo, PublishToSubject
p, client1, foo, Publish
p, client1, foo, SetStreamReadonly
p, client1, foo, FetchPartitionMetadata
p, client1, foo, SetCursor
p, client1, foo, FetchCursor
p, client1, group:orders, ConsumerGroup
```

Refer to [Casbin ACL models](https://github.com/casbin/casbin#examples) for details on ACL model and policy.

In this example, `client1` is authorized to perform a set of actions on stream
`foo`, and to use consumer group `orders`.

**NOTE**:
- In order to connect to a server, the client will systematically call `FetchMetadata` to fetch servers's connection metadata. Thus, a client must always have `FetchMetadata` permission on resource `*`.
- Cursors need `SetCursor` and `FetchCursor` on the stream. The server stores
  them in its internal `__cursors` stream itself; no permission on `__cursors`
  is needed. Clients can't publish to the internal streams (`__cursors`,
  `__activity`); they can still subscribe to them with a `Subscribe`
  permission.
- A denied call returns the gRPC status `PermissionDenied`; a certificate with
  an empty common name gets `Unauthenticated`.
- Every client needs `FetchMetadata` on `*`, which lists all streams, their
  subjects and partitions, and any group's coordinator: names aren't secret.
  Subscribing to `__cursors` shows every group's committed positions, and
  `__activity` shows stream and group events; grant `Subscribe` on them only
  to clients that should see that.

### Stream subjects

Each stream is attached to a NATS subject. Subjects in the cluster's internal
namespace (`<clustering.namespace>.`, `liftbridge-default.` by default) are
reserved: no stream, `PublishToSubject` call or ack inbox may use them. With
authorization enabled, a stream's subject must also be literal (no `*` or `>`
wildcards) and not used by another stream, and a client-chosen ack inbox may
not be another stream's subject: permissions are granted per stream name, and
a stream sharing another's subject would read and write its messages.
- `policy.csv` is the local file to store authorization policy. A corrupted file may result in API fails to server requests (due to policy configuration errors), or API crashes ( if the `policy.csv` is totally corrupted).

### Consumer groups

Every consumer-group operation needs the action `ConsumerGroup` on the object
`group:<group id>`: joining and leaving, fetching assignments (the members'
heartbeat), reporting the coordinator, subscribing as a member, and the
group's cursors (cursor ids `__group:<group id>`). Joining also needs
`Subscribe` on every stream the member lists, since members are only assigned
partitions of those streams.

A Go client consuming stream `foo` as part of group `orders` needs:

```csv
p, client1, *, FetchMetadata
p, client1, foo, Subscribe
p, client1, foo, SetCursor
p, client1, foo, FetchCursor
p, client1, group:orders, ConsumerGroup
```

Authorization is per group, not per member: consumer ids aren't tied to client
certificates, so a client allowed on a group can act as any of its members.
Give a group's permission only to the clients that run its consumers. The
`group:` prefix keeps group names apart from stream names in the policy.
`Subscribe` on the listed streams is checked when a member joins; revoking it
later doesn't take back partitions the member already holds until it leaves
or the group rebalances.

As mentioned, currently Liftbridge does not sync policies across server nodes
in the cluster, so permissions are local to each server node. A client's calls
can land on different nodes (any broker, the group coordinator, the partition
leader), so every node needs the same `policy.csv`. To add or remove a policy,
edit `policy.csv` on each node and reload it as described below.

### Permission reload

After a modification in `policy.csv` file, to signal Liftbridge to take into account the changes, it is required to perform one of the following actions:

- Restart the server completely ( cold reload)

- Send a `SIGHUP` signal to the server's running process to signal a reload of authorization policy (hot reload). Liftbridge handles `SIGHUP` signal to reload safely permissions without restarting.