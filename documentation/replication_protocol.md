---
id: replication-protocol
title: Replication Protocol
---

Liftbridge relies on Raft for metadata replication and leadership election.
However, for replication of streams, rather than using Raft or other
quorum-based techniques, we use a technique [similar to
Kafka](https://www.confluent.io/blog/hands-free-kafka-replication-a-lesson-in-operational-simplicity/).
For each stream partition, we maintain an in-sync replica set (ISR), which is all
of the replicas currently up to date with the leader (at partition creation time,
this is all of the replicas). During replication, the leader writes messages to a
write-ahead log, and we only wait on replicas in the ISR before committing. If
a replica falls behind or fails, it's removed from the ISR. If the leader
fails, any replica in the ISR can take its place. If a failed replica catches
back up, it rejoins the ISR. The general partition replication process is as
follows:

1. Client creates a partition with a `ReplicationFactor` of `n`.
1. Metadata leader selects `n` replicas to participate and one leader,
   attempting to select the replicas and leader who have the minimum partitions
   already assigned (this comprises the initial ISR).
1. Metadata leader replicates the partition via Raft to the entire cluster. This
   process also assigns a monotonically increasing `Epoch` to the partition as
   well as a `LeaderEpoch`. All replicas store a durable cache of each
   `LeaderEpoch` and the offset of the first message for the epoch used for
   recovery purposes described below.
1. The nodes participating in the partition initialize it, and the leader
   subscribes to the partition's internal NATS subject.
1. The leader initializes the high watermark (`HW`) to -1. This is the offset of
   the last committed message in the partition (-1 meaning, initially, no
   messages are committed).
1. The leader begins sequencing messages from NATS and writes them to the log
   uncommitted.
1. Followers consume from the leader's log to replicate messages to their own
   log. We piggyback the leader's `HW` and `LeaderEpoch` on these responses.
   Replicas update their `LeaderEpoch` cache as needed and periodically
   checkpoint the `HW` to stable storage. If the `LeaderEpoch` on the response
   does not match the expected `LeaderEpoch`, the follower drops the response.
   The same is true if the offset of the first message in the response is less
   than the expected next offset. The follower uses the leader's `HW` to update
   their own `HW`.
1. Followers acknowledge they've replicated the message via replication
   requests to the leader.
1. Once the leader has heard from the ISR, the message is committed and the
   `HW` is updated.

Note that clients only see committed messages in the log.

When a follower has caught up with the leader's log (i.e. it reaches the
leader's log end offset, or LEO), the leader will register a _data waiter_ for
the follower on the log. This waiter is used to signal when new messages have
been written to the log. Upon catching up, followers will receive an empty
replication response from the leader and sleep for a duration
`replica.max.idle.wait` to avoid overloading the leader with replication
requests. After sleeping, they will make subsequent replication requests. Even
if data is not available, this will ensure timely health checks occur to avoid
spurious ISR shrinking. If new messages are written while a follower is idle,
the data waiter is signalled which causes the leader to send a notification to
the follower to preempt the sleep and begin replicating again. The leader also
notifies an idle follower when the high watermark advances past the one in its
last replication response (it is usually answered before the leader commits
the offset it reported), so followers learn the high watermark promptly.

## Failure Modes

There are a variety of failures that can occur in the replication process. A
few of them are described below along with how they are mitigated.

### Partition Leader Failure

If a follower suspects the leader has failed, it will notify the metadata
leader. Reports name the leader and its `LeaderEpoch`, and only count toward
replacing that leader in that epoch. If the metadata leader receives reports
from the majority of the ISR within a bounded period, it selects a new leader
from the ISR, applies this update to the Raft group, and notifies the replica
set. The change only takes effect if, when it's applied, the reported leader
is still the leader in the same `LeaderEpoch` and the new leader is still in
the ISR; ISR changes requested by a leader likewise only take effect if it's
still the leader in the epoch it made the request in.

Committed messages are always preserved during a leadership change, but
uncommitted messages could be lost. When a partition leader is changed, the
partition's `Epoch` is incremented. A new leader counts only the offsets its
followers report in its own `LeaderEpoch` when advancing the HW. A leader that
is the only ISR member (and meets the minimum ISR size) has committed its whole
log as soon as its term starts. Otherwise, after a crash before the HW
checkpoint, its HW would stay below messages it had already committed until the
next publish.

### Metadata Leader Failure

If the metadata leader fails, Raft will handle electing a new leader. The
metadata Raft group stores the leader and ISR for every stream, so failover of
the metadata leader is not a problem.

### Partition Follower Failure

If the partition leader detects that a follower has failed or fallen too far
behind, it removes the replica from the ISR by notifying the metadata leader.
This results in incrementing the partition's `Epoch`. The metadata leader
replicates this fact via Raft. The partition leader continues to commit messages
with fewer replicas in the ISR, entering an under-replicated state.

When a failed follower is restarted (and whenever a replica starts following a
new leader), it reconciles its log with the leader's before fetching. It sends
a `LeaderEpoch` offset request with the latest `LeaderEpoch` in its log; the
leader answers with the largest `LeaderEpoch` in its own log at or below that
one and that epoch's last offset. The follower truncates its log after that
offset (or after its own end of that epoch, if smaller), repeating the request
for older epochs while it has epochs the leader doesn't, which removes any
messages that diverge from the leader's log. If the leader has no epoch to
compare with (retention removed the start of its log), the follower keeps only
what its HW covers. The replica then begins fetching messages from the leader
after the end of its log. Once the replica has
caught up, it's added back into the ISR and the system resumes its fully
replicated state. Adding a replica back into the ISR results in incrementing
the partition's `Epoch`.

### Server That Lost Its Data

A server whose data directory is lost (disk replaced, volume recreated) and that
comes back with the same `clustering.server.id` has none of the messages it was
counted as having.

The metadata records which servers take part in the cluster: each server is
admitted once, by its first join (or, for a server that bootstrapped the
cluster, by asking once it runs). A server asks to join only when it has no
Raft state. Each join carries a nonce, so a retry whose first answer was lost
gets the same answer. A new join from an admitted server means it lost its
data. Before letting it back, the metadata leader commits one entry that, for
every partition the server is a replica of:

- removes it from the ISR, if the ISR has other members;
- moves the leadership, if it led the partition, to another ISR member;
- makes the leader forget what it knew of the server's log (an ISR addition
  requested for it, its fetch progress).

The server doesn't start any partition until it has applied that entry, so it
never leads from the state it had before. It records that it's joining in a
`joining-without-data` file in its data directory first, so a restart before
it's done joins again. It then catches up as a follower and rejoins each ISR
like any other. Until it does, an ISR can be below the minimum ISR size, and
publishes that need it wait.

Servers started with bootstrap flags join as well when they have no state:

- `raft.bootstrap.peers`: the server asks the other servers first. If an
  established member answers, it joins without bootstrapping: its peers list
  may be a minority of the cluster since. Otherwise it bootstraps (a new
  cluster) and also joins.
- `raft.bootstrap.seed`: the server asks the other servers in
  `clustering.seeds` first. If one has state, it joins instead of
  bootstrapping. It bootstraps only once all of them answered that they have
  none.

A server that lost its data has also forgotten its metadata Raft log and the
votes it cast. Until it's past its join, it neither votes nor campaigns, and
refuses leadership transfers: otherwise it could help elect a server that lacks
committed metadata. Two exceptions:

- A server admitted for the first time had nothing to lose, so it votes once
  it's admitted.
- In peers mode, when a majority of the peers (counting itself) is joining too
  and no established member answers, a new cluster is forming, and the first
  election needs their votes. A majority of the peers losing their data at
  once looks the same: Raft can't recover from that safely anyway.

Waiting instead of voting means the cluster has no leader while the servers
that kept their data can't make a quorum without the wiped one. For example:

- a 2-node cluster with one node wiped;
- a 3-node cluster with one wiped and another down, until it's back.

As an escape hatch, an operator who accepts that the cluster may lose committed
metadata can let such a server vote: append ` fresh` to the first line of its
`joining-without-data` file (after the nonce) and restart it. It's still reset
when it rejoins.

A partition whose only ISR member was that server has no copy of its committed
messages left in sync. Leading it with an empty log would truncate any replica
that was out of sync but still has older messages. So the partition stays
offline, and the server marks it with a `lost-data` file in the partition's
directory. To accept the loss and bring the partition back empty, remove that
file and restart the server.

We truncate uncommitted messages from the log using the `LeaderEpoch` rather
than the HW because there are certain edge cases that can result in data loss
or divergent log lineages with the latter. This has been [described in
detail](https://cwiki.apache.org/confluence/display/KAFKA/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation)
by the maintainers of Kafka.

## Replication RPC Protocol

Replication RPCs are made over internal NATS subjects. Replication requests for
a partition are sent to `<namespace>.repl.<stream token>.<partition>` which is a
subject the partition leader subscribes to. (The stream token is the stream
name encoded as a single NATS subject token: lowercase base32, no padding.) Request and response payloads are
prefixed with the [Liftbridge envelope header](./envelope_protocol.md). The
request data is a [protobuf](https://github.com/liftbridge-io/liftbridge/blob/8bee0478da97711dc2a8e1fdae8b2d2e3086c756/server/proto/internal.proto#L87-L90)
containing the ID of the follower and the offset they want to begin fetching
from. The NATS message also includes a random [reply
inbox](https://nats-io.github.io/docs/developer/sending/replyto.html) the
leader uses to send the response to.

The leader response uses a binary format consisting of the following:

```plaintext
   0     1     2     3     4     5     6     7     8     9     10    11    12    13    14    15
+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+...
|                  LeaderEpoch                  |                       HW                      |...
+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+-----+...
|<-------------------8 bytes------------------->|<-------------------8 bytes------------------->|
```

The remainder of the response consists of message data. If the follower is
caught up, there won't be any message data. The `LeaderEpoch` and `HW` are
always present, so there are 16 bytes guaranteed in the response after the
envelope header.

The `LeaderEpoch` offset requests also use internal NATS subjects similar to
replication RPCs. These requests are sent to
`<namespace>.offset.<stream token>.<partition>`. The request and response both use a
[protobuf](https://github.com/liftbridge-io/liftbridge/blob/8bee0478da97711dc2a8e1fdae8b2d2e3086c756/server/proto/internal.proto#L92-L98)
containing the `LeaderEpoch` and offset, respectively. Like replication,
responses are sent to a random reply subject included on the NATS request
message.

Notifications of new data or of a high watermark advance are sent on the NATS
subject `<namespace>.notify.<serverID>`. This is also a protobuf containing the
stream name and ID of the partition. Upon receiving this
notification, the follower preempts the replication loop for the respective
partition, if idle, to begin replicating.
