---
id: configuration
title: Configuration
---

Liftbridge provides limited configuration through command-line flags and full
configuration using a configuration file. Flags will always take precedent
over settings in the configuration file.

The configuration file is passed in using the `--config` flag:

```shell
$ liftbridge --config liftbridge.yaml
```

To get a full list of the CLI flags, use the `--help` flag:

```shell
$ liftbridge --help
NAME:
   liftbridge - Lightweight, fault-tolerant message streams

USAGE:
   liftbridge [global options] command [command options] [arguments...]

VERSION:
   v1.9.0

COMMANDS:
   help, h  Shows a list of commands or help for one command

GLOBAL OPTIONS:
   --config FILE, -c FILE                    load configuration from FILE
   --server-id value, --id value             ID of the server in the cluster if there is no stored ID (default: random ID)
   --namespace value, --ns value             cluster namespace (default: "liftbridge-default")
   --clustering-listen HOST:PORT             listen for other Liftbridge nodes on HOST:PORT (default: 127.0.0.1:9393)
   --clustering-advertise HOST:PORT          address other nodes should use to reach this one, HOST:PORT (default: the listen address)
   --clustering-seeds HOST:PORT[,HOST:PORT]  other nodes to connect to, HOST:PORT[,HOST:PORT]
   --clustering-secret value                 shared secret authenticating nodes (required when --clustering-listen isn't loopback; prefer the config file)
   --data-dir DIR, -d DIR                    store data in DIR (default: "/tmp/liftbridge/<namespace>")
   --port value, -p value                    port to bind to (default: 9292)
   --tls-cert value                          server certificate file
   --tls-key value                           private key for server certificate
   --level value, -l value                   logging level [debug|info|warn|error] (default: "info")
   --raft-bootstrap-seed                     bootstrap the Raft cluster by electing self as leader if there is no existing state
   --raft-bootstrap-peers value              bootstrap the Raft cluster with the provided list of peer IDs if there is no existing state
   --help, -h                                show help
   --version, -v                             print the version
```

## Configuration File Format

The configuration file uses a YAML format. The configuration settings are
described below. Settings follow a hierarchical pattern delimited by periods.
The full, flattened name or nested names can be used. For example:

```yaml
logging.level: debug
logging.recovery: true
logging.raft: true
```

The above configuration is equivalent to:

```yaml
logging:
  level: debug
  recovery: true
  raft: true
```

## Example Configuration File

An example configuration file is shown below.

```yaml
---
listen: localhost:9293
host: localhost
data.dir: /tmp/liftbridge/server-2
activity.stream.enabled: true

# Configure logging.
logging:
  level: debug
  raft: true

# Connect this node to the rest of the cluster.
clustering:
  listen: 0.0.0.0:9393
  seeds:
    - node-a:9393
    - node-b:9393
    - node-c:9393
  secret: change-me

# Specify message stream settings.
streams:
  retention.max:
    age: 24h
    messages: 100
  compact.enabled: true

# Specify cluster settings.
clustering:
  server.id: server-2
  raft.bootstrap.seed: true
  replica.max.lag.time: 20s
```

## Overriding Configuration Settings with Environment Variables

For configuration set in the configuration file the value can be overridden
with environment variables prefixed with `LIFTBRIDGE_`. The key must exist in
the config file to be overridden.

For example using the config file from above one could override the host and
logging level with:

```sh
env LIFTBRIDGE_HOST=liftbridge.example.com \
  LIFTBRIDGE_LOGGING_LEVEL=error \
  liftbridge --config config.yaml
```

## Configuration Settings

Below is the list of Liftbridge configuration settings, including the name of
the setting in the configuration file and the CLI flag if it exists.

| Name | Flag | Description | Type | Default | Valid Values |
|:----|:----|:----|:----|:----|:----|
| listen | | The server listen host/port. This is the host and port the server will bind to. If this is not specified but `host` and `port` are specified, these values will be used. If neither `listen` nor `host`/`port` are specified, the default listen address will be used. | string | 0:0:0:0:9292  | |
| host | | The server host that is advertised to clients, i.e. the address clients will attempt to connect to based on metadata API responses. If not set, `listen` will be returned to clients. This value may differ from `listen` in situations where the external address differs from the internal address, e.g. when running in a container. If `listen` is not specified, the server will also bind to this host. | string | localhost | |
| port | port, p | The server port that is advertised to clients. See `host` for more information on how this behaves. | int | 9292 | |
| tls.key | tls-key | The private key file for server certificate. This must be set in combination with `tls.cert` to enable TLS. | string | |
| tls.cert | tls-cert | The server certificate file. This must be set in combination with `tls.key` to enable TLS. | string | |
| tls.client.auth.enabled |  | Enforce client-side authentication via certificate. | bool | false |
| tls.client.auth.ca |  | The CA certificate file to use when authenticating clients. | string | |
| tls.client.authz.enabled |  | Enable ACL authorization on streams and consumer groups. Requires `tls.key`, `tls.cert`, `tls.client.auth.enabled`, `tls.client.auth.ca`, `tls.client.authz.model` and `tls.client.authz.policy`; the server refuses to start without them. See [Authentication and Authorization](./authentication_authorization.md#authorization). | bool | false |
| tls.client.authz.model | | ACL authorization configuration model. See [Casbin ACL example](https://github.com/casbin/casbin#examples) | string | |
| tls.client.authz.policy | | ACL authorization policy defenition file. See [Casbin ACL example](https://github.com/casbin/casbin#examples) | string | |
| logging.level | level, l | The logging level. | string | info | [debug, info, warn, error] |
| logging.recovery | | Log messages resulting from the replay of the Raft log on server recovery (prefixed with `-->`), at the configured level. Without it, only warnings and errors are logged during replay (as configured by `logging.level`), and replayed changes are logged at debug level. | bool | false | |
| logging.raft | | Enables logging in the Raft subsystem. | bool | false | |
| logging.nats | | Enables informational and debug logging for the NATS server running inside Liftbridge. Its warnings and errors (for example route failures) are always logged. | bool | false | |
| data.dir | data-dir, d | The directory to store data in. | string | /tmp/liftbridge/namespace | |
| batch.max.messages | | The maximum number of messages to batch when writing to disk. | int | 1024 |
| batch.max.time | | The maximum time to wait to batch more messages when writing to disk. | duration | 0 | |
| metadata.cache.max.age | | The maximum age of the cached list of brokers `FetchMetadata` returns, when every reachable member answered. A list missing a reachable member is kept at most 5s, any change in the members or their routes refreshes the list, and an expired list for an unchanged cluster is served while it's refreshed. | duration | 2m | |
| streams | | Write-ahead log configuration for message streams. | map | | [See below](#streams-configuration-settings) |
| clustering | | Broker cluster configuration. | map | | [See below](#clustering-configuration-settings) |
| activity | | Meta activity event stream configuration. | map | | [See below](#activity-configuration-settings) |
| cursors | | Cursor management configuration. | map | | [See below](#cursors-configuration-settings) |
| groups | | Consumer group configuration. | map | | [See below](#groups-configuration-settings) |

### Removed NATS Settings

Liftbridge runs NATS inside every node and isn't configured to use another
NATS server. The `nats.servers`, `nats.user`, `nats.password`, `nats.tls.*` and
`nats.embedded.config` settings, and the `--nats-servers` and
`--embedded-nats-config` flags, were removed: setting one fails startup. Use
the `clustering.listen`, `clustering.seeds` and `clustering.secret` settings
below to connect nodes. `nats.embedded` and `--embedded-nats` are accepted with
a deprecation warning and have no effect.

### Streams Configuration Settings

Below is the list of the configuration settings for the `streams` section of the
configuration file. These settings are applied globally to all streams.
However, streams can be individually configured when they are created,
overriding these settings.

| Name | Flag | Description | Type | Default | Valid Values |
|:----|:----|:----|:----|:----|:----|
| retention.max.bytes | | The maximum size a stream's log can grow to, in bytes, before we will discard old log segments to free up space. A value of 0 indicates no limit. | int64 | 0 | |
| retention.max.messages | | The maximum size a stream's log can grow to, in number of messages, before we will discard old log segments to free up space. A value of 0 indicates no limit. | int64 | 0 | |
| retention.max.age | | The TTL for stream log segment files, after which they are deleted. A value of 0 indicates no TTL. | duration | 168h | |
| cleaner.interval | | The frequency to check if a new stream log segment file should be rolled and whether any segments are eligible for deletion based on the retention policy or compaction if enabled. | duration | 5m | |
| flush.interval | | How often each stream log's new messages are flushed to disk (fsync), and its high watermark checkpointed, if less than 5s (they are every 5s otherwise; larger values have no effect). Each flush of a busy log costs a couple of fsyncs: keep it well above your disk's fsync latency times the number of partitions. Server-wide; durability against a node failure mainly comes from replication (see Deployment). | duration | 0 (every 5s) | |
| segment.max.bytes | | The maximum size of a single stream log segment file in bytes. Retention is always done a file at a time, so a larger segment size means fewer files but less granular control over retention. | int64 | 268435456 | |
| segment.max.age | | The maximum time before a new stream log segment is rolled out. A value of 0 means new segments will only be rolled when `segment.max.bytes` is reached. Retention is always done a file at a time, so a larger value means fewer files but less granular control over retention. | duration | value of `retention.max.age` | |
| compact.enabled | | Enables stream log compaction. Compaction works by retaining only the latest message for each key and discarding older messages. The frequency in which compaction runs is controlled by `cleaner.interval`. | bool | false | |
| compact.max.goroutines | | The maximum number of concurrent goroutines to use for compaction on a stream log (only applicable if `compact.enabled` is `true`). | int | 10 | |
| auto.pause.time | | The amount of time a stream partition can go idle, i.e. not receive a message, before it is automatically paused. A value of 0 disables auto pausing. | duration | 0 | |
| auto.pause.disable.if.subscribers | | Disables automatic stream partition pausing when there are subscribers. | bool | false | |
| concurrency.control | | Enable Optimistic Concurrency Control on message publishing for all streams. | bool | false | |
| encryption | | Enable encryption of data stored on server (encryption of data-at-rest). *NOTE: if enabled, an environment variable `LIFTBRIDGE_ENCRYPTION_KEY` must be set to a valid 128 bit or 256 bit AES key.* | bool | false | |

### Clustering Configuration Settings

Below is the list of the configuration settings for the `clustering` section of
the configuration file.

| Name | Flag | Description | Type | Default | Valid Values |
|:----|:----|:----|:----|:----|:----|
| server.id | server-id, id | ID of the server in the cluster. | string | random id | string with no spaces or periods |
| namespace | namespace, ns | Cluster namespace. It prefixes every internal NATS subject and names the internal NATS cluster, so nodes only connect to nodes with the same namespace. | string | liftbridge-default | ASCII letters, digits, `-` and `_`, with single dots between them |
| raft.snapshot.retain | | The number Raft log snapshots to retain on disk. | int | 2 | |
| raft.snapshot.threshold | | Controls how many outstanding logs there must be before taking a snapshot. This prevents excessive snapshots when a small set of logs can be replayed. | int | 8192 | |
| raft.cache.size | | The number of Raft logs to hold in memory for quick lookup. | int | 512 | |
| raft.bootstrap.seed | raft-bootstrap-seed | Bootstrap the Raft cluster by electing self as leader if there is no existing state. If this is enabled, `raft.bootstrap.peers` should generally not be used, either on this node or peer nodes, since cluster topology is not being explicitly defined. Instead, peers should be started without bootstrap flags which will cause them to automatically discover the bootstrapped leader and join the cluster. This is equivalent to setting `raft.bootstrap.peers` to be just this server, and it should only be enabled on one server in the cluster. | bool | false | |
| raft.bootstrap.peers | raft-bootstrap-peers | Bootstrap the Raft cluster with the provided list of peer IDs if there is no existing state. This should generally not be used in combination with `raft.bootstrap.seed` since it is explicitly defining cluster topology and the configured topology will elect a leader. Note that once the cluster is established, new nodes can join without setting bootstrap flags since they will automatically discover the elected leader and join the cluster. If `raft.bootstrap.peers` is set on multiple servers, it is recommended to set the full list of peers on each rather than a subset to avoid potential issues when setting `raft.max.quorum.size`. | list | | |
| raft.max.quorum.size | | The maximum number of servers to participate in the Raft quorum. Any servers added to the cluster beyond this number will participate as non-voters. Non-voter servers operate as normal but are not involved in the Raft election or commitment processes. Limiting this number allows the cluster to better scale since Raft requires a minimum of `N/2+1` nodes to perform operations. The should be set to the same value on all servers in the cluster. A value of 0 indicates no limit. | int | 0 | |
| replica.max.lag.time | | If a follower hasn't sent any replication requests or hasn't caught up to the leader's log end offset for at least this time, the leader will remove the follower from ISR. | duration | 15s | |
| replica.max.leader.timeout | | If a leader hasn't sent any replication responses for at least this time, the follower will report the leader to the controller. If a majority of the replicas report the leader, a new leader is selected by the controller. | duration | 15s | |
| replica.max.idle.wait | | The maximum amount of time a follower will wait before making a replication request once the follower is caught up with the leader. This value should always be less than `replica.max.lag.time` to avoid frequent shrinking of ISR for low-throughput streams. | duration | 10s | |
| replica.fetch.timeout | | Timeout duration for follower replication requests. | duration | 3s | |
| shutdown.handoff.timeout | | How long a graceful shutdown may spend preparing partitions before stopping: the server hands off the leadership of partitions it leads to a caught-up ISR member (then leaves their ISR while they keep at least `min.insync.replicas` members) and leaves the ISR of partitions it follows (while they keep at least max(2, `min.insync.replicas`) members), so clients don't wait for `replica.max.leader.timeout` and `replica.max.lag.time`. Partitions are handed off a few at a time; one whose handoff already started finishes even past the timeout (normally within a second, up to about 13s if the metadata leader is unresponsive). Keep it below your orchestrator's stop timeout (e.g. Docker's 10s, Kubernetes' `terminationGracePeriodSeconds`). 0 disables it. | duration | 5s | |
| min.insync.replicas | | Specifies the minimum number of replicas that must acknowledge a stream write before it can be committed. If the ISR drops below this size, messages cannot be committed. | int | 1 | [1,...] |
| replication.max.bytes | | The maximum payload size, in bytes, a leader can send to followers for replication messages. This controls the amount of data that can be transferred for individual replication requests. If a leader receives a published message larger than this size, it will return an ack error to the client. NATS's maximum payload follows this setting (at least 1MB), so it also bounds the size of a published message; up to 64MB. Setting it too low will preclude the replication of messages larger than it and negatively impact performance. This value should also be the same for all servers in the cluster. | int | 1048576 | |
| listen | clustering-listen | Address the route listener binds to: other Liftbridge nodes connect here. Loopback by default (and a node without `secret` accepts no routes); set a reachable address for a multi-node cluster. Port 0 picks a free port. | host:port | 127.0.0.1:9393 | |
| advertise | clustering-advertise | Route address other nodes should dial, if it differs from `listen` (NAT, containers). | host:port | | |
| seeds | clustering-seeds | Route addresses of other nodes to connect to. Give every node the full list; its own address is ignored. Required unless the node bootstraps the cluster (`raft.bootstrap.seed` or `raft.bootstrap.peers`). | list | | |
| secret | clustering-secret | Shared secret routes are authenticated with. Required for a node with `seeds` (or other `raft.bootstrap.peers`), and whenever `listen` isn't loopback. Without it, a node requires a random secret of its own and accepts no routes. Sent in clear without route TLS; see [Clustering](./embedded_nats.md#securing-routes). Prefer the config file over the flag. Can't start with `$2`. | string | | |
| tls.cert | | Certificate this node presents on routes. Enables route TLS with `tls.key` and `tls.ca` (all three or none). | string | | |
| tls.key | | Private key for `tls.cert`. | string | | |
| tls.ca | | CA that route peers' certificates must chain to (any key usage). Use a CA dedicated to the cluster's nodes. Hostnames aren't checked (peers are dialed by IP). | string | | |

### Activity Configuration Settings

Below is the list of the configuration settings for the `activity` section of
the configuration file.

| Name | Flag | Description | Type | Default | Valid Values |
|:----|:----|:----|:----|:----|:----|
| stream.enabled | | Enables the activity stream. This will create an internal stream called `__activity` which events will be published to. | bool | false | |
| stream.publish.timeout | | The timeout for publishes to the activity stream. This is the time to wait for an ack from the activity stream, which means it's related to `stream.publish.ack.policy`. If the ack policy is `none`, this has no effect.  | duration | 5s | |
| stream.publish.ack.policy | | The ack policy to use for publishes to the activity stream. The value `none` means publishes will not wait for an ack, `leader` means publishes will wait for the ack sent when the leader has committed the event, and `all` means publishes will wait for the ack sent when all replicas have committed the event. | string | all | [none, leader, all] |

### Cursors Configuration Settings

Below is the list of the configuration settings for the `cursors` section of
the configuration file.

| Name | Flag | Description | Type | Default | Valid Values |
|:----|:----|:----|:----|:----|:----|
| stream.partitions | | Sets the number of partitions for the internal `__cursors` stream which stores consumer cursors. A value of 0 disables the cursors stream. This cannot be changed once it is set. | int | 0 | |
| stream.replication.factor | | Sets the replication factor for the `__cursors` stream which stores consumer cursors. A value of -1 sets the replication factor to the number of servers in the cluster at the time the cursors stream is created. This cannot be changed once it is set. | int | -1 | |
| stream.auto.pause.time | | The amount of time a partition in the internal `__cursors` stream can go idle, i.e. not receive a cursor update or fetch, before it is automatically paused. A value of 0 disables auto pausing. | duration | 1m | |

### Consumer Groups Configuration Settings

Below is the list of the configuration settings for the `groups` section of
the configuration file.

| Name | Flag | Description | Type | Default | Valid Values |
|:----|:----|:----|:----|:----|:----|
| consumer.timeout | | If a consumer hasn't sent a request to fetch partition assignments to the group coordinator for at least this time, the coordinator will remove the consumer from the group. | duration | 15s | 
| coordinator.timeout | | If a group coordinator hasn't responded to assignment requests for at least this time, the member will report the coordinator to the controller. If a majority of the group members report the coordinator, a new coordinator is selected by the controller.| duration | 15s | |

