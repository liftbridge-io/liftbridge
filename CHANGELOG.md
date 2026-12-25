# Changelog

## Versioning Convention

Starting with this release, Liftbridge uses **CalVer** (Calendar Versioning) in the format `YY.MM.PATCH`:
- `YY` - Two-digit year (e.g., 26 for 2026)
- `MM` - Month (1-12)
- `PATCH` - Patch number within the month

This replaces the previous semantic versioning (v1.x.x) to better reflect the project's release cadence.

---

## Unreleased

### Breaking Changes
- **The API and the Go client live in this repository.** `api/api.proto` is
  the gRPC API; the Go client and the generated Go code are the module
  `github.com/liftbridge-io/liftbridge/client/v3` (directory `client/`; the
  API code is the package `.../client/v3/api`), replacing `github.com/liftbridge-io/go-liftbridge/v3` and
  `github.com/liftbridge-io/liftbridge-api/v3`, which were never tagged. The
  go-liftbridge and liftbridge-api repositories keep v2.
- **`go install github.com/liftbridge-io/liftbridge@...` no longer works**: the
  server builds against `./client` through a `replace` directive, which Go
  refuses for `go install` with a version. Use the release binaries, the
  Docker image, or `go install .` in a clone.
- **Streams are identified by name only; the API no longer exposes NATS**
  (API v3, Go client `github.com/liftbridge-io/liftbridge/client/v3`). `CreateStream` takes no subject or
  load-balance group; `PublishToSubject` and client ack inboxes are gone;
  messages no longer carry a NATS subject or reply subject; acks carry the
  partition instead of subjects. Each stream's NATS subjects are internal,
  derived from the cluster namespace and the stream name, so a stream only
  receives what is published to it: fan-out of one subject to several
  streams, wildcard subjects and load-balance groups no longer exist,
  including for streams created by earlier versions. Messages published to a
  stream's NATS subject by anything other than a Liftbridge node are dropped.
  The protobuf package is unchanged, so v2 clients keep working for what
  still exists (fields v3 removed are ignored; `PublishToSubject` returns
  Unimplemented); Go programs move to the v3 client as a whole.
- **Upgrading needs a full stop**: nodes of this version and earlier ones
  can't be mixed in a cluster (they neither replicate nor forward publishes
  to each other). Stop every server, upgrade them all, then start them.
- **Stream names are validated** (#502): 1-249 bytes of printable characters,
  no leading or trailing whitespace, none of `/ \ , < > : " | ? *`, not ending
  in `.`, not `.`, `..` or a Windows device name (`CON`, `NUL`, `COM1`...), and
  not differing from an existing stream's name only by case or Unicode
  normalization (both would share a directory on macOS and Windows). Existing
  streams keep working, but two existing streams whose names differ only by
  case already share one directory there, and this can't separate them.
- **`clustering.namespace` is validated**: ASCII letters, digits, `-` and
  `_`, with single dots between them.
- Messages stored by earlier versions keep the `subject` and `reply` headers
  they were stored with; new messages don't have them.
- **NATS runs inside every node and is no longer exposed.** Liftbridge no
  longer connects to an external NATS server or exposes one: each node runs
  NATS internally, and nodes connect to each other through routes, so no node
  (not even the bootstrap seed) is a single point of failure for the
  cluster's network. Connect nodes with the new `clustering.listen` (default
  `127.0.0.1:9393`), `clustering.seeds` (required unless the node bootstraps
  the cluster) and `clustering.secret` (required when listening off
  loopback); `clustering.advertise` and `clustering.tls.*` are optional, with
  matching `--clustering-*` flags. See
  [Clustering](./documentation/embedded_nats.md).
  - `clustering.secret` is required for any node that connects to others
    (seeds or other bootstrap peers), even on loopback; without one, a node
    accepts no routes. Without route TLS the secret travels in clear: use
    `clustering.tls.*` on networks you don't control.
  - NATS's maximum payload follows `clustering.replication.max.bytes` (at
    least 1MB, up to 64MB), replacing the NATS server's own setting.
  - Removed: `nats.servers`, `nats.user`, `nats.password`, `nats.tls.*`,
    `nats.embedded.config`, `--nats-servers` and `--embedded-nats-config`;
    setting one fails startup. `nats.embedded` and `--embedded-nats` are
    accepted with a deprecation warning and have no effect.
  - Applications can no longer publish to or capture Liftbridge's NATS
    subjects directly; use the Liftbridge API.
  - Go embedders: `Config.NATS`, `Config.EmbeddedNATS` and
    `Config.EmbeddedNATSConfig` were removed.
  - NATS's own warnings and errors are now always logged; `logging.nats`
    controls its informational output.
- **Go 1.27**: building Liftbridge requires Go 1.27.4 or later (Go 1.25 is no
  longer supported upstream). Docker images build with `golang:1.27-alpine`.
- **Consumer groups need a policy with authorization enabled**: joining,
  leaving, fetching assignments, reporting the coordinator, subscribing as a
  group member, and the group's cursors now require the action
  `ConsumerGroup` on `group:<group id>`; joining also requires `Subscribe` on
  each listed stream. Before upgrading, add the lines to `policy.csv` on every
  node and reload it (SIGHUP), then roll out the new binary. See
  [Authentication and Authorization](./documentation/authentication_authorization.md#consumer-groups).
- **Clients can't publish to internal streams** (`__cursors`, `__activity`):
  Publish returns InvalidArgument and PublishAsync a BAD_REQUEST error. The
  server writes them itself, so a `Publish` permission on `__cursors` is no
  longer needed for cursors.
- **Incomplete authorization configuration fails startup**:
  `tls.client.authz.enabled` now requires `tls.key`, `tls.cert`,
  `tls.client.auth.enabled`, `tls.client.auth.ca`, `tls.client.authz.model`
  and `tls.client.authz.policy`.
- **`tls.client.authz.enabled` is read from its own key.** Earlier versions
  took its value from `tls.client.auth.enabled`. A configuration with
  `tls.client.authz.enabled: false`, client authentication on and a model and
  policy set used to enforce authorization; it now refuses to start, so set
  `tls.client.authz.enabled: true` to keep enforcing it. One with
  `tls.client.authz.enabled: true` and client authentication off used to run
  without authorization; it now refuses to start.
- **Invalid values for `tls.client.auth.enabled` and `tls.client.authz.enabled`
  are errors** (for example `yes`); they used to read as false.
- **Stream subjects can't use the cluster's internal namespace**
  (`<clustering.namespace>.`), and neither can `PublishToSubject` subjects or
  ack inboxes. With authorization enabled, stream subjects must also be
  literal and unique, and ack inboxes can't be another stream's subject.
- **Clients can't pause or set readonly the internal streams.**

### Security
- Subscribe checks authorization before subscribing, so a denied group
  subscription can no longer replace the partition's current group member or
  resume a paused stream (#470).
- The consumer-group APIs are authorized (see Breaking Changes).
- A stream's subject wasn't checked, so a client allowed to create one stream
  could attach it to an internal subject or another stream's subject and read
  or write data it had no permission for, including consumer groups' cursors
  (see Breaking Changes).
- `tls.client.authz.enabled` was read from `tls.client.auth.enabled`'s value
  (see Breaking Changes).
- Publish checks authorization first, like every other call.
- Authorization failures return the gRPC status `PermissionDenied` (and
  `Unauthenticated` for a certificate with no common name) instead of
  `Unknown`, with the same messages; a policy evaluation error returns
  `Internal`.
- NATS server URLs are redacted in logs and connection errors: user, password
  and token credentials no longer appear (#468).
- Dependencies: nats-server v2.15.3, nats.go v1.56.0, grpc v1.85.0, protobuf
  v1.36.12, golang.org/x/net, klauspost/compress and their dependencies, which
  resolves the open security advisories.

### Improvements
- **Graceful shutdown hands off partition leadership**: a server stopping
  gracefully (SIGTERM/SIGINT, or `Server.Stop`) left its partitions' followers
  to notice it was gone after `replica.max.leader.timeout` (15s) and its
  leaders to drop it from the ISR after `replica.max.lag.time` (15s), so
  `AckPolicy_ALL` publishes stalled for up to ~30s per stopped server (every
  server, in a rolling restart). Now, within the new
  `clustering.shutdown.handoff.timeout` (default 5s, 0 disables), it hands off
  each partition it leads to a caught-up ISR member, after taking no more
  publishes for it and letting received ones commit, then leaves its ISR
  (while it keeps at least `min.insync.replicas` members); and it leaves the
  ISR of partitions it follows (while they keep at least
  max(2, `min.insync.replicas`) members), as in Kafka's controlled shutdown.
  Failures are logged and the stop continues; followers' failover still
  covers it. The server reports NOT_SERVING on its health check while it
  does this. Publishes in flight during the handoff can fail with an ack
  timeout and should be retried by the client; with `AckPolicy_LEADER`,
  messages the new leader hadn't replicated yet are lost, as on any leader
  change. Keep the timeout below your orchestrator's stop timeout (Docker:
  10s). It only works once the metadata leader runs this version (until then
  each stop spends about 2s before falling back to failover). Applications
  embedding the server: `Stop` can take up to the timeout longer; tests that
  stop a server to simulate a failure should set it to 0. A leader now only
  adds a replica back to the ISR after it fetched since leaving it, reporting
  every committed message.

- **Graceful shutdown hands off partition leadership several partitions at a
  time** ([#494](https://github.com/liftbridge-io/liftbridge/issues/494)):
  partitions were handed off one at a time (~300ms each), so the default
  `clustering.shutdown.handoff.timeout` covered only ~15–45 led partitions.
  Up to four handoffs now run at once, which roughly doubles that (the
  metadata leader still applies their Raft operations one at a time; see
  #512). A handoff that started finishes past the timeout (normally within a
  second; up to about 13s if the metadata leader is unresponsive).

### Bug Fixes
- **Consumer groups could differ between servers after a stream was deleted
  (#503).** A server replaying its Raft log applied the deletion to its groups
  only once replay finished, with another group epoch than the other servers,
  and any server could apply later group changes before the deletion. Groups
  now drop a deleted stream as part of the deletion entry on every server; a
  replaying server still waits to delete the stream's data.
- **A server that lost its data directory lost committed messages when it
  rejoined (#563).** A server that came back with an empty data directory and
  the same server ID kept its ISR memberships and leaderships. It could lead
  with an empty log, and the next publish then dropped the replicas that held
  the data and overwrote the partition from offset 0.
  - **The fix:** the metadata leader recognizes such a server when it joins.
    Before admitting it, it removes the server from every ISR that has other
    members and moves its leaderships. The server starts its partitions only
    after that (also after a restart in between), then catches up and rejoins
    the ISRs.
  - **Where it was the only in-sync replica,** the partition stays offline
    (marked with a `lost-data` file) instead of leading empty, which would
    truncate out-of-sync replicas that still have older messages.
  - **Admission:** the metadata records the servers that take part in the
    cluster (their first join, or a bootstrapping server asking once it
    runs). Only a new join from an admitted server resets it. Each join
    carries a nonce, so a retried join whose answer was lost gets the same
    answer.
  - **Servers started with bootstrap flags:**
    - **Peers mode** (`raft.bootstrap.peers`): a server without state
      bootstraps and also joins in the background, holding its partitions
      until it's admitted.
    - **Seed mode** (`raft.bootstrap.seed`): a server without state asks the
      other servers in `clustering.seeds` first. If one has cluster state, it
      joins instead of starting a second cluster. It bootstraps only once all
      of them answered that they have none (an answer counts only from the
      seed's address), and waits (logging why) while any hasn't. A seed with
      no other seeds asks for 5 seconds; a seed with no secret bootstraps at
      once.
  - **Shipped deployments:** `k8s/` and `docker/dev-cluster` now start the
    servers a cluster is created with in peers mode. In k8s, the fixed
    `INITIAL_REPLICAS` sets that list; pods added later join.
  - **Votes:** a server that lost its data has also forgotten its metadata
    log and votes. It doesn't vote, campaign or take a leadership transfer
    until it has caught up, unless it's a new server or part of a new peers
    cluster. Otherwise its vote could elect a server missing committed
    metadata. A cluster whose servers with data can't make a quorum without
    it waits instead: for example a 2-node cluster with one node wiped. See
    the replication protocol docs for the escape hatch.
  - **Peers mode:** a peers-mode server without state also asks the other
    servers first, and joins without bootstrapping if an established member
    answers. Its peers list may be a minority of a cluster that grew.
  - **Upgrade:** the fix adds metadata operations that servers built before
    it can't apply. Upgrade every server before one rejoins without its data.
    Members of an existing cluster ask to be admitted once they run the new
    build.
- **Committed data hidden after a crash (#532).** The high watermark is
  checkpointed every few seconds, so after a `kill -9` it could come back below
  messages that had been acked. Two cases were affected:
  - **The leader is the only in-sync replica** (every single-replica stream,
    and `__cursors` on a single node). These messages stayed invisible until
    the next publish, and a committed cursor read back as -1. A leader that is
    the only in-sync replica (and meets the minimum ISR size) now marks its
    whole log committed when its term starts.
  - **A new cursor partition leader that hadn't yet learned the last commit.**
    After a failover, it could serve (and cache) an older cursor or -1. It now
    waits until it has committed its log. Until then, `FetchCursor` answers a
    retryable `Unavailable`, never a stale cursor. After a leader crash, that
    lasts until the dead leader leaves the ISR
    (`clustering.replica.max.lag.time`, 15s by default), and for as long as
    the ISR is below the minimum ISR size. `SetCursor` can't commit in that
    window either.
  - **The cursor cache** no longer keeps a value older than the log's:
    - one cached in an earlier term, when this server leads again;
    - one read before a leadership change;
    - one read while a concurrent `SetCursor` committed;
    - one read while a `SetCursor` that failed for its caller was still
      pending.
  - **Readonly partitions:** a subscriber to a single-replica readonly
    partition no longer waits forever at the end after such a crash.
- **Go client consumer groups (#539).**
  - **Lost offsets:** a message delivered just as a subscription started
    could have its offset dropped, and a replaced subscription's stream could
    move the new one's offset back. Offsets are now recorded on the
    subscription itself, which is stored before its stream starts.
  - **`Close` hung:** calling `Close` from a handler, or when leaving the
    group failed, could hang or leave the consumer open. Now `Close` doesn't
    wait for handler calls, admits none once it starts, and closes the
    consumer even if leaving fails (returning the error).
  - **Cancelled `Subscribe`:** a consumer whose `Subscribe` context was
    cancelled stayed half alive and couldn't subscribe again. Cancelling now
    leaves the group (one rebalance) and allows a new `Subscribe`.
  - **Stalled partitions:** a partition whose subscription ended (paused, or
    no leader for longer than `ResubscribeWaitTime`) was never consumed again
    until the group changed. It's now subscribed to again at the next
    assignment check, starting after the last message consumed.
  - **Readonly partitions:** a readonly partition read to its end isn't
    subscribed to again, and its last position is committed. The server now
    answers a subscription that starts past a readonly partition's end with
    `ErrReadonlyPartition` instead of an invalid-argument error.
  - **Reassigned partitions:** when the group reassigned a partition to the
    same consumer, the new subscription restarted from the last committed
    position, redelivering what was consumed since. It now continues after
    the last message consumed.
- **`FetchMetadata` hung while a cluster member was down (#536).** It waited
  for the down member until the caller's deadline, then failed, and served
  a stale list for up to `metadata.cache.max.age`. It now:
  - waits only for members the server has a route to, so it answers at once
    when a member's process dies;
  - when a reachable member doesn't answer, waits at most 3 s, or until
    shortly before the caller's deadline, and returns the brokers that
    answered;
  - shares one broker survey between concurrent calls.

  A list missing a reachable member is kept at most 5 s, and any change in
  the members or their routes (including a restart on a new address)
  refreshes it. Brokers that didn't answer aren't listed; partitions still
  name them. go-liftbridge v2.4.0 panics on `ReadISRReplica` when the metadata
  lists no ISR member of a partition (with this change and before it): use
  the Go client in this repository.
- **Client keepalive was rejected:** the client API now allows gRPC keepalive
  pings every 5 s or more (the default rejected anything more frequent than 5
  min with GOAWAY), and pings idle client connections after 1 min to close
  dead ones.
- **The Go client never recovered from a server failure (#538, #541):**
  after a server died, every publish routed to it failed with `EOF` until
  the client was restarted, and `Connect` failed while any listed server was
  unreachable. Measured with `bench/failover`:

  | Scenario | Before | After |
  |---|---|---|
  | Leader killed (`kill -9`) | Never recovered | 30.1 s (the cluster's leader failover) |
  | Leader frozen 40 s (`kill -STOP`) | 42 s, only after it resumed | 30 s |
  | Leader killed, restarted after 10 s | Never recovered | 12.6 s |
  | Single node killed, restarted after 5 s | Never recovered | 6 s |

  The client's connections now:
  - are owned by gRPC and reconnect on their own;
  - outlive the context given to `Connect`;
  - ping idle servers (`KeepaliveInterval`, 10s).

  Publishes skip servers that are down: 64 hashring points per server,
  spreading a down server's partitions over the rest. A publish in flight
  on a server that goes down fails at once with the new
  `ErrBrokerUnavailable`, which matches `ErrAckTimeout`. When no server is
  up, publishes and RPCs wait within their context (or `AckWaitTime`) and
  fail with `ErrNoBrokers`. The client refreshes its metadata on its own
  (`MetadataRefreshInterval`, 30s, and when a server goes down or comes
  back). `Connect` succeeds as long as one server is reachable, and reports
  the connection error, not a timeout, when none is. Subscriptions are no
  longer cut when a publish stream breaks.
- **Go client:**
  - **Partial broker metadata panicked:** reading from an ISR replica that
    the metadata didn't list panicked. Unlisted replicas and ISR members are
    now skipped, and with no known ISR member the client reads from the
    leader.
  - **`PublishAsync` handlers fired after an error:** a `PublishAsync` that
    returned an error could still fire its handler later with
    `ErrAckTimeout`. The handler is now removed whenever a publish returns
    an error, and the ack timeout timer starts only once the message is sent
    (still measured from the call).
  - **`Close` could deadlock (#540):** `Close` deadlocked with acks arriving,
    and when called from an ack handler.
  - **Subscriptions ended silently:** a subscription ended silently when its
    connection was replaced. It now resubscribes, or with
    `ResubscribeWaitTime(0)` reports the error. A subscription that keeps
    breaking right after resubscribing backs off (100ms doubling to 5s).
    After cancel or `Close` it no longer reports a final error, or spins
    until `ResubscribeWaitTime`.
  - **Publishing after `Close`:** it returns the new `ErrClientClosed`.
  - **Leaks:** connections leaked when `Connect`, a metadata refresh or a
    broker's status check failed.
- **A Publish whose ack didn't arrive before the deadline failed with an
  unknown error** instead of `DeadlineExceeded` (and `Canceled` when the
  client canceled), because the context's error wasn't mapped to a status
  code (#526).
- **PublishAsync counted a message that failed to publish as in flight**, so
  closing the stream waited for an ack that couldn't come (#525).
- **A malformed authorization policy row crashed the server** (#528): a row
  with an empty first field panicked inside casbin's policy loader, at startup
  or on SIGHUP. Now the server refuses to start, or on SIGHUP keeps the
  previous policy, and logs the file and line of the bad row.
- **SIGHUP during startup raced with the authorization enforcer being set**:
  signal handling starts before the API server, and the SIGHUP handler read
  the enforcer the API server assigns without synchronization (#527).
- **Cursors and the activity stream with authorization enabled**: the
  server's own writes went through client authorization, so the activity
  stream failed and cursors needed a `Publish` permission on `__cursors`.

- **Commit logs survive power loss**
  ([#482](https://github.com/liftbridge-io/liftbridge/issues/482),
  [#506](https://github.com/liftbridge-io/liftbridge/issues/506)): nothing
  fsynced segment data, so after a power loss or OS crash (unlike a process
  kill) a log could fail to open (a segment other than the last one
  incomplete, or a cleanly closed index over lost data) or silently lose
  committed messages (a compacted or truncated segment replaced by an
  unsynced copy). Now data is made durable before what vouches for it: a
  segment is synced before the next one is created, a log is synced before
  its index on close, a compacted or truncated copy is synced before it
  replaces the original (and the directory after), a truncation is durable
  before the leader epoch checkpoint records it, and a lowered high
  watermark checkpoint is synced. New messages are flushed periodically
  (`streams.flush.interval`, by default every 5s with the high watermark
  checkpoint, which is now only rewritten when it changed). A failed fsync of
  a log on a flush, roll, truncation or segment replacement stops the server
  instead of being retried (the data it was for may be lost).
- **Stopping a server while it starts no longer panics**
  ([#480](https://github.com/liftbridge-io/liftbridge/issues/480)): a stop
  (e.g. a signal) racing startup could close an internal channel twice, or
  leak the Raft join subscription; the join request handler also waited on
  Raft without a deadline.
- **A segment roll no longer races an append**
  ([#484](https://github.com/liftbridge-io/liftbridge/issues/484)): an
  age-based segment roll (`streams.segment.max.age`) from the log cleaner
  could happen while an append was writing to the active segment, so the new
  segment's base offset overlapped the messages the append added to the old
  one (duplicate offsets; after a crash during that write, a log that refused
  to open). Rolls and appends are now serialized.
- **PublishAsync stops handling a request once authorization refused it**:
  the refusal was returned to the client, but the request was then processed
  like any other.
- **A shutdown handoff whose request failed no longer leaves the stopped
  server in the new leader's ISR**: a leader change the stopping server gave
  up on (its request timed out) could still apply on the metadata leader, and
  the stopped server stayed in the new leader's ISR, which waited for it to
  commit until `replica.max.lag.time`. Now the stopping server settles such a
  change (it asks to keep the leadership in a new epoch, which only one of the
  two can do) and leaves the new leader's ISR if the change applied.
- **Crash recovery for segments** ([#479](https://github.com/liftbridge-io/liftbridge/issues/479)):
  if the process died between writing a message to a segment's log file and
  writing its index entry, the segment reopened with bytes past the end of its
  index, and the next message was written after them: the log held two entries
  for the same offset and replicas diverged. Opening a log now reconciles each
  segment's log and index: in the segment that was being written, valid
  messages past the index are indexed and partial or corrupt data at the end is
  truncated; an index that doesn't match its log is rebuilt (validating each
  message's size, CRC and offset); leftover temporary segments from an
  interrupted truncation or compaction are removed; and leader epochs missing
  from the epoch checkpoint are recovered from the log. Other segments are
  never truncated: if one doesn't match its index and has invalid data, the log
  fails to open with an error instead.
- **Graceful shutdown on SIGTERM**: only SIGINT and SIGHUP were handled, so
  `docker stop`, Kubernetes and systemd (which send SIGTERM) killed the server
  without shutting it down. SIGTERM now shuts down gracefully like SIGINT, and
  a second SIGTERM or SIGINT while shutting down exits immediately with status
  1. The Kubernetes entrypoint script now `exec`s Liftbridge so it receives the
  signal (bash as PID 1 didn't forward it, and pods waited for SIGKILL).
  Applications embedding the server that handle signals themselves can set
  the new `Config.DisableSignalHandling` (Go API only) so the server installs
  no signal handlers; otherwise SIGTERM now stops the server and exits the
  process, as SIGINT already did.
- **SIGHUP without authorization no longer crashes the server**: it
  dereferenced the authorization enforcer, which only exists when TLS client
  authorization is configured.
- **Shutdown races with the Raft FSM**: `Stop` closed every stream before
  shutting down Raft, and didn't wait for Raft to stop before closing its log
  store. Metadata changes could still be applied while (or after) streams were
  closed, recreating partitions or racing their shutdown, and an in-flight apply
  could panic with "database not open". Raft is now shut down first, and `Stop`
  waits for it before closing streams and its store. The activity stream
  dispatcher and the metadata leadership loop no longer panic or hang when
  Raft shuts down under them, and `Stop` runs every step even if one fails
  (closing all streams and partitions), returning the combined errors.
- **Followers could truncate acknowledged messages after a leader change**: a
  replica becoming follower asks the new leader where its log ends before
  fetching. If the new leader hadn't subscribed yet (which is common: the Raft
  leader node applies the change first) the request failed immediately with
  "no responders", which wasn't retried, and the follower fell back to
  truncating its log to its high watermark. If that follower was then elected
  leader before catching up, messages above its stale high watermark were lost
  (issue #38). Followers now retry until the leader answers or the follower is
  stopped, and never fetch before truncating; a leader that never answers is
  still reported after `clustering.replica.max.leader.timeout`.
- **Old leaders could answer for the new leader**: a server that had lost
  leadership but not yet applied the change still answered leader epoch offset
  requests with its own log end, which could include uncommitted messages.
  Requests now carry the requester's leader epoch, and only a server leading in
  that epoch (or a later one) answers; anyone else stays silent, so a stale
  server can't beat the real leader's answer either. Requests from replicas on
  earlier versions are answered if leading, as before.
- **Followers reconcile with the leader through leader epochs**: a follower
  truncates its log to where it diverges from the new leader's before
  fetching. That answer could be wrong in several ways, each leaving a
  follower with messages that differ from the leader's at the same offsets: a
  leader epoch's start offset meant the offset before its first message when a
  leader recorded it and its first message when a follower replicated it;
  compaction and replicating a compacted range moved epoch starts to the first
  surviving message; the leader didn't say which epoch its answer was for, so
  a follower whose latest epoch the leader never had kept messages from it;
  and a leader whose log start retention or compaction had moved past the
  follower's epochs answered as if it had them. Epoch start offsets no longer
  depend on who recorded them (a new leader records its epoch before it
  answers anyone; where compaction removed messages a replica may record an
  epoch as starting earlier, never later, which only makes followers truncate
  more), the leader's answer names the epoch it describes or says it has none, and followers repeat the exchange for older epochs until their log
  is a prefix of the leader's (as in Kafka's KIP-279). When the leader has no
  epoch to compare with, the follower keeps only what its high watermark
  covers. A follower that never reached its leader no longer truncates to its
  high watermark when it stops following (which could drop committed messages
  above a stale one); a `follower-untruncated` file left in a partition
  directory by a development build is removed on startup. The
  `leader-epoch-checkpoint` file is now version 1; version 0 files are
  discarded and rebuilt from the log when it opens. Earlier versions can't
  read version 1 files: to roll back, delete `leader-epoch-checkpoint` from
  each partition directory first. Mixed-version clusters aren't supported.
- **Followers learn the high watermark as it advances**
  ([#491](https://github.com/liftbridge-io/liftbridge/issues/491)): a caught-up
  follower's fetch was answered with the high watermark before the leader
  advanced it for the offset the fetch reported, and the leader only woke idle
  followers for new data, so a follower (and reads from it with
  `ReadISRReplica`, and its high watermark checkpoint) lagged up to
  `clustering.replica.max.idle.wait` (10s by default) behind the leader. Now
  the leader also wakes an idle follower when the high watermark advances past
  what it last sent it.
- **Warnings and errors are no longer dropped while replaying the Raft log at
  startup** ([#489](https://github.com/liftbridge-io/liftbridge/issues/489)):
  unless `logging.recovery` was enabled, all log output was discarded during
  replay, including warnings from recovering commit logs after an unclean
  shutdown (a torn tail truncated, an index rebuilt, leader epochs rebuilt).
  Now only debug and info output is suppressed. Replayed ISR shrinks
  (including falling below the minimum ISR) and skipped entries are logged at
  debug level, so a restart doesn't reprint the ISR history as warnings and
  errors.
- **Log cleaning no longer loses or resurrects messages when a log is closed
  or truncated meanwhile**
  ([#488](https://github.com/liftbridge-io/liftbridge/issues/488)): compaction
  took any read error for the end of a segment, so a log closed while it was
  compacting (pausing the partition, deleting the stream, shutting down)
  replaced segments with partial or empty copies, losing committed messages
  for good; and cleaning installed a segment list computed before a
  concurrent truncation (a follower reconciling with a new leader), bringing
  back truncated segments and leaving the active segment out of the list. Now
  compaction installs each rewritten segment under the log lock, only if the
  log is still open and the segment is still part of it, unchanged since it
  was rewritten, and stops if a truncation reached the high watermark it
  compacts up to; retention changes the segment list under the lock; read
  errors abort instead of truncating the copy; rolling a new segment is atomic
  with truncation; and readers in a segment retention deletes move on instead
  of failing. A truncation waits at most for one segment to be installed (its
  renames and reopening its index). Compaction also no longer rewrites
  segments it has nothing to remove from on every run.
- **Partitions start after a restart covered by a snapshot, or after a
  snapshot installed at runtime**
  ([#498](https://github.com/liftbridge-io/liftbridge/issues/498)): restored
  partitions only started when replay applied a particular entry, so a server
  whose metadata was all in a snapshot (a quiet cluster), or that installed a
  snapshot from the metadata leader after lagging behind, kept them stopped
  (neither leading nor following) until another restart. Now the server
  restores the latest snapshot itself before starting Raft, replays every
  entry it had when it started as recovered (replay used to stop at the
  commit index a new metadata leader reports, which can be stale, so a
  replayed stream deletion could remove the data of the stream recreated after
  it), and starts the partitions once those entries are applied or were
  overwritten (an entry that replaced them is applied as new). A snapshot
  installed at runtime starts its partitions too; this server's partitions in
  it are fenced as after a restart (#487), and a failure to start them is
  retried instead of making Raft send the snapshot again.
  Each stream's data directory now records which incarnation of the stream it
  holds (`.stream`, the stream's creation time). When replay finishes or a
  snapshot is installed, data of another incarnation (a stream deleted and
  recreated while this server was down, or before it applied the change) is
  reset and directories of streams that no longer exist are removed; a new
  stream doesn't reuse another incarnation's data either. Directories written
  by earlier versions have no record and are kept as before. No snapshot is
  taken mid-replay. If the latest snapshot can't be opened or decoded, the
  server now fails to start instead of falling back to an older one (which
  would skip the entries in between).
- **A restarted partition leader no longer continues its leader epoch**
  ([#487](https://github.com/liftbridge-io/liftbridge/issues/487)): a server
  that led a partition and restarted (a crash or power loss, or a stop whose
  leadership handoff was disabled or failed) led it again in the same epoch,
  with state it no longer had. Writes aren't fsynced, so its log may have lost
  a tail its followers still held; followers didn't reconcile (same epoch),
  kept their old messages and diverged while the leader wrote different ones
  at the same offsets, and ISR additions it requested before restarting could
  still apply. Now a server never leads an epoch it may have led before it
  started: it asks the other ISR members how far their logs go and hands the
  partition off to the one with the longest log (then leaves the ISR until it
  has caught up), or, if its own log is the longest, leads in a new epoch,
  which its followers reconcile with. It waits for every ISR member to answer,
  for at most `replica.max.lag.time`, before deciding (a member silent longer
  would have been dropped from the ISR by a leader anyway); partitions without
  other replicas aren't affected. A server becoming leader also lowers a high
  watermark past its log end to the log end, and a leader no longer counts an
  offset a follower reports past its own log end. Upgrading: stop every
  server first (a leader change to the same leader is now allowed), as for
  the fixes below.
- **Adding a replica back to the ISR can no longer lose committed messages**
  ([#492](https://github.com/liftbridge-io/liftbridge/issues/492)): the
  partition leader kept committing without the replica until its own server
  applied the change, while the metadata leader (which elections read) could
  add it first, so messages acknowledged with `AckPolicy_ALL` in between could
  be missing on a replica that was then elected. From the moment the leader
  requests the addition until it applies on the leader, commits also wait for
  that replica; a replica is requested only after it fetched in the current
  term, reporting every committed message. Requests name the partition epoch
  they expect and apply only at that epoch, and pausing or resuming a stream
  now changes its partitions' epoch, so a late request can't apply. A replica
  that stops fetching while its addition is pending stalls `AckPolicy_ALL`
  commits until it's added and then dropped (about 1–2×
  `replica.max.lag.time`), or, if the metadata quorum is down, until it's
  back. Upgrading: as for the fixes below, stop every server first and don't
  roll back. Not covered yet: a partition leader restarting in the same leader
  epoch ([#487](https://github.com/liftbridge-io/liftbridge/issues/487)).
- **Leader elections and ISR changes can no longer lose committed messages**
  ([#478](https://github.com/liftbridge-io/liftbridge/issues/478),
  [#486](https://github.com/liftbridge-io/liftbridge/issues/486)): an
  election picked its candidate from the ISR before proposing the change and
  nothing checked it again, so a replica removed from the ISR in between (while
  the leader committed messages without it) could still become leader; a report
  about an earlier leader could start an election against a later one; an ISR
  shrink or expand from a leader that had just been replaced could still apply
  (a stale shrink could remove the new leader from its own ISR); and a leader
  re-elected after its followers truncated counted their offsets from its
  previous term toward the high watermark, committing and acknowledging
  messages they no longer had. Elections and ISR changes are now validated
  after the Raft barrier and again when applied (entries written by earlier
  versions apply as before, so replaying their logs gives the same state), and
  a leader term counts only offsets its followers report in it (after a leader
  change, commits wait for each ISR follower's first fetch). A leader that isn't
  in its own ISR (corrupt snapshots, #354, or stale ISR changes applied by
  earlier versions) asks to be added through Raft instead of adding itself on
  one server, and replication requests must carry the current leader epoch.
  **Upgrading:** stop every server, upgrade, then start them; don't run this
  version alongside earlier ones (servers would disagree on which metadata
  changes apply) and don't roll back once it has run.
- **Leader changes no longer block metadata updates**: follower truncation used
  to run inside the Raft FSM, blocking all metadata changes on the server while
  it waited for the new leader. It now runs in the follower's own goroutine.
- **~10 s commit stall after a leader change**: after a failed fetch the follower
  waited `clustering.replica.max.idle.wait` (10 s by default) before retrying,
  delaying commits for `AckPolicy_ALL` publishes. It now retries with a short
  backoff (50 ms up to 1 s).
- **Stopping a follower now waits for its replication loop**, so it never
  overlaps the next leader or follower term. Closing or deleting a partition
  stops it and, if that succeeded, waits for all of its leader and follower
  goroutines (including a term being stopped concurrently by a leader change)
  before closing or deleting the log. A follower appending to a closed log during shutdown or
  stream deletion could panic.
- **Leader failover needed a fresh quorum only once**: after a partition or
  consumer group failover, the witnesses that triggered it were kept, so a
  single report about the next leader triggered another failover without a
  quorum. Witnesses now reset after each failover.
- **Partition leader step-down didn't wait for its goroutines**: the helpers
  that register partition goroutines took their `sync.WaitGroup` by value
  (since 2022), so a partition stepping down as leader returned without waiting
  for its message processing loop, commit loop and replicators to exit. Stepping
  down now waits for them.
- **Log segment could be wiped on shutdown during a leader change**: if server
  shutdown closed a partition while the Raft FSM was stepping it down, the
  step-down could continue on the closed partition and truncate its closed log,
  replacing the segment on disk with an empty one. A closing partition no longer
  starts a new leader or follower term, and truncating a closed commit log now
  returns `ErrCommitLogClosed`.
- **Failed leader transition leaked goroutines**: if becoming leader failed after
  the leader goroutines started (e.g. a NATS subscription error), they kept
  running with no way to stop them. They are now stopped and any subscriptions
  already made are removed.
- **Duplicate replication and auto-pause loops**: becoming follower (and the
  auto-pause timer on becoming leader) started goroutines that read the leader,
  epoch and stop channel after the partition lock was released. Under rapid
  leader changes a late goroutine could pick up the next term's values, leaving
  two loops running for that term.

---

## v26.01.1 (2026-01-21)

### Breaking Changes
- **Versioning**: Changed from semantic versioning (v1.x.x) to CalVer (YY.MM.PATCH)
- **Go version**: Minimum requirement changed from 1.21 to 1.25.6
- **Version variable**: `server.Version` changed from `const` to `var` for build-time injection

### New Features

#### Reverse Subscription Support ([#290](https://github.com/liftbridge-io/liftbridge/issues/290))
Added the ability to subscribe to streams in reverse order (newest to oldest messages).

**Use Cases**:
- **Consumer cursor optimization**: Finding the latest cursor position is now O(k) instead of O(n), where k is the number of updates per cursor vs n total messages
- **Recent events display**: UIs can show the most recent messages first without scanning the entire stream
- **Debugging**: Quickly examine recent messages when troubleshooting issues
- **Event search**: Find recent occurrences of specific events by reading backwards

**API Changes**:
- Added `Reverse` boolean field to `SubscribeRequest` protobuf message
- When `Reverse=true`, messages are delivered from newest to oldest
- Works with all start positions (`LATEST`, `EARLIEST`, `OFFSET`, `TIMESTAMP`)
- Compatible with both committed and uncommitted reads

**Implementation**:
- Added `ReverseReader` and `MessageReader` interface in commitlog package
- Added `reverseIndexScanner` for backward index traversal
- Added `reverseSegmentScanner` for backward segment reading
- Optimized `getLatestCursorOffset()` to use reverse subscription internally

**Example** (using go-liftbridge):
```go
// Subscribe in reverse order starting from the latest message
client.Subscribe(ctx, "my-stream", func(msg *lift.Message, err error) {
    fmt.Println(msg.Offset(), string(msg.Value()))
}, lift.StartAtLatestReceived(), lift.Reverse())
```

#### GitHub Actions Release Workflow
Added automated release workflow triggered by `release/*` branches:
- **Multi-platform binaries**: darwin/amd64, darwin/arm64, linux/amd64, linux/arm64, windows/amd64, windows/arm64
- **Linux packages**: Debian (.deb) and RPM (.rpm) for amd64/arm64
- **Docker images**: Multi-arch images pushed to `ghcr.io/liftbridge-io/liftbridge`
- **Automated testing**: Runs full test suite, binary verification, and Docker image tests before release
- **Draft releases**: Creates GitHub draft release with all artifacts and checksums

#### Package Installation
Linux packages now include:
- Systemd service file (`/lib/systemd/system/liftbridge.service`)
- Default configuration (`/etc/liftbridge/liftbridge.yaml`)
- Data directory (`/var/lib/liftbridge/data`)
- Dedicated `liftbridge` user/group

#### Anonymous Telemetry
Added opt-out telemetry to help improve Liftbridge by collecting anonymous usage statistics.

**What's Collected**:
- Instance ID (random UUID, persistent per installation)
- Liftbridge version
- OS information (name, version, architecture)
- CPU cores (physical/logical)
- Total system memory

**Privacy**:
- No message data, stream names, or personally identifiable information
- No network addresses, credentials, or performance metrics
- Data sent to `telemetry.basekick.net` every 24 hours
- Easy opt-out via configuration or environment variable

**Configuration**:
```yaml
telemetry:
  enabled: false  # Set to false to disable
  interval:
    seconds: 86400  # Default: 24 hours
```

Or via environment variables:
```bash
export LIFTBRIDGE_TELEMETRY_ENABLED=false
```

See the [Telemetry Documentation](https://docs.basekick.net/liftbridge/operations/telemetry) for full details.

#### Performance Optimizations & Benchmark Tools
Added benchmark tools and server-side optimizations achieving **241K msgs/sec** throughput.

**Benchmark Results** (single node, RF=1, 256-byte messages):
| Configuration | Throughput | Latency (P99) |
|--------------|------------|---------------|
| 1 publisher, synchronous | ~30K msgs/sec | 306µs |
| 1 publisher, pub-batch=100 | ~139K msgs/sec | 1.0ms |
| 4 publishers, pub-batch=100 | ~241K msgs/sec | 2.0ms |
| 256 publishers, synchronous | ~200K msgs/sec | 1.4ms |

For comparison, NATS JetStream achieves ~220K msgs/sec with similar settings.

**Optimizations**:
- Fast path for RF=1 partitions (skips commit queue for LEADER/NONE ack policies)
- Timer-based message batching support

**Benchmark Tools**:
- `bench/producer` - Producer benchmark with HDR histogram latency tracking
- `bench/consumer` - Consumer benchmark for throughput measurement
- Support for concurrent publishers and async batching (`--pub-batch` flag)

### Dependencies Updated
| Package | Before | After |
|---------|--------|-------|
| `github.com/hashicorp/raft` | v1.1.2 | v1.7.3 |
| `github.com/hashicorp/go-hclog` | v0.14.1 | v1.6.2 |
| `github.com/liftbridge-io/nats-on-a-log` | v0.0.0-20200818 | v0.0.0-20251217 |

### Code Changes
- Fixed raft bootstrap with `RaftMaxQuorumSize`: ensure local server is always
  a voter to support raft v1.7.3's pre-vote protocol requirement
- Migrated CI from CircleCI to GitHub Actions
- Updated `server/version.go` to support build-time version injection via ldflags

### Docker Updates
- Updated all Dockerfiles to Go 1.25-alpine
- Updated dev-cluster NATS image from 2.6.4 to 2.12.3
- Updated dev-cluster base image from debian:stretch-slim to debian:bookworm-slim
- Added VERSION build argument for proper version tagging
- Optimized Dockerfile layer caching
- Removed obsolete docker/circleci/ folder

### Bug Fixes

#### Segment Deletion Edge Case
Fixed a bug where partial deletion failure could leave the system in an inconsistent state.

**Problem**: If segment file deletion failed partway through (e.g., due to permissions or I/O error), some segments would be deleted while others remained, but an error was returned. This could cause data inconsistency.

**Solution**: Implemented a mark-then-delete approach:
1. All segments are first marked as deleted (atomic per-segment), removing them from the read path
2. File deletion is then attempted for each segment
3. If file deletion fails, segments are already marked deleted and won't be visible to readers
4. Remaining files will be cleaned up on the next cleanup cycle

**Changes**:
- Added `deleted` flag to segment struct with `MarkDeleted()` and `IsDeleted()` methods
- Added `deleteSegments()` helper to `deleteCleaner` implementing the two-phase approach
- Refactored `applyMessagesLimit`, `applyBytesLimit`, and `applyAgeLimit` to use the new helper

#### Corrupt Index File Recovery ([#411](https://github.com/liftbridge-io/liftbridge/issues/411))
Fixed a startup panic when index files become corrupted.

**Problem**: If an index file became corrupted (e.g., due to unclean shutdown, disk errors), Liftbridge would panic on startup with "corrupt index file" error and fail to start. This left users unable to recover without manual intervention.

**Solution**: Implemented automatic index rebuild from the log file:
1. When corruption is detected during index initialization, the corrupt index is deleted
2. A new index is created and rebuilt by scanning the log file
3. All valid message entries are re-indexed from the log data
4. Server startup proceeds normally with the rebuilt index

**Changes**:
- Added `rebuildIndex()` method to segment that scans log file and recreates index entries
- Modified `setupIndex()` to catch `errIndexCorrupt` and attempt automatic recovery
- Added tests for corrupt index detection and recovery scenarios

#### Snapshot Restore Panic ([#414](https://github.com/liftbridge-io/liftbridge/issues/414))
Fixed a startup panic when restoring from a Raft snapshot.

**Problem**: When a node started and restored state from a Raft snapshot, it would panic with a nil pointer dereference at `partition.go:1311`. This occurred because partitions were trying to start leader/follower loops before the API server was initialized.

**Solution**: Mark streams and consumer groups as "recovered" during snapshot restore, deferring their startup until `finishedRecovery()` is called after log replay completes. This ensures `s.api` is initialized before partitions attempt to start.

**Changes**:
- Modified `Restore()` in fsm.go to pass `recovered=true` to `applyCreateStream()` and `applyCreateConsumerGroup()`

#### Signal Handling Race with Embedded NATS ([#373](https://github.com/liftbridge-io/liftbridge/issues/373))
Fixed a race condition when using embedded NATS that could prevent graceful shutdown.

**Problem**: When Liftbridge runs with embedded NATS (`EmbeddedNATS: true`), both servers registered their own signal handlers for SIGINT/SIGTERM. Whichever handler ran first would win - if NATS won, it would call `os.Exit()` immediately, preventing Liftbridge from performing graceful shutdown (closing partitions, draining NATS connections, stopping Raft).

**Solution**: Set `opts.NoSigs = true` when creating the embedded NATS server, disabling NATS's signal handling and allowing Liftbridge to handle all signals for proper graceful shutdown.

**Changes**:
- Modified `startEmbeddedNATS()` in server.go to set `opts.NoSigs = true`

#### Leader Not In ISR Panic ([#354](https://github.com/liftbridge-io/liftbridge/issues/354))
Fixed a nil pointer dereference when a partition leader is not in the ISR.

**Problem**: When restoring from a Raft snapshot, if the snapshot contained inconsistent state where a partition's leader was not in its ISR (In-Sync Replicas), the server would panic with a nil pointer dereference at `partition.go:812`. This could happen if a node was removed from the ISR via ShrinkISR but a snapshot was taken before a new leader election occurred.

**Solution**: Added a defensive nil check in `becomeLeader()`. If the leader is not found in the ISR, it logs a warning and adds itself to the ISR with the current offset, allowing the server to recover from the corrupt state.

**Changes**:
- Modified `becomeLeader()` in partition.go to check if the server is in the ISR before accessing it
- Added auto-recovery logic to add self to ISR if missing
- Added test case `TestPartitionBecomeLeaderNotInISR` to verify the fix

### Raft v1.7.3 Compatibility
This release enables compatibility with hashicorp/raft v1.7.3, which includes:
- Pre-vote protocol (enabled by default)
- go-msgpack v2 upgrade
- CommitIndex API
- Various performance and stability improvements

### Maintainers
Project is now maintained by [Basekick Labs](https://github.com/basekick-labs),
creators of [Arc](https://github.com/basekick-labs/arc).

---

## Previous Releases

For releases prior to v26.01.1, see the [GitHub Releases](https://github.com/liftbridge-io/liftbridge/releases) page.
