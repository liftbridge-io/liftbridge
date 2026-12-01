# Benchmarks

`bench/run-matrix.sh` runs a fixed scenario matrix against a single node and a
local 3-node cluster (embedded NATS on node 1, the typical setup) and writes
`results.jsonl` (one JSON result per run), `rss.jsonl`, `env.json` and
`summary.md`. `bench/compare.sh` compares two builds with reps interleaved; a
difference counts only when the rep ranges don't overlap.

```shell
bench/run-matrix.sh --quick                    # harness smoke test (~2 min)
bench/run-matrix.sh --reps 5                   # baseline (~45 min)
bench/compare.sh ./lb-old old ./lb-new new 5   # A/B
```

Server settings are pinned in `bench/server.conf`. Liftbridge doesn't fsync, so
results are page-cache numbers. Each scenario uses a fresh stream (deleted
after), each topology session fresh data directories.

| Scenario | Topology | Load | Shows |
|---|---|---|---|
| S1 | single | 256B, ack leader, 1 publisher | per-message latency |
| S2 / S2x2 | single | 256B, 64 publishers (in 1 / 2 processes) | peak small-message throughput; x2 shows when the client is the limit |
| S3 | single | 4KB, 64 publishers | medium messages |
| S4-50k/80k | single | 256B open loop at fixed rates | latency under load |
| S5-64K/512K/900K | single | 8 publishers | large records vs the 1MB NATS limit |
| S6 | single | 64 partitions | many partitions |
| R1 | single | read 2M messages over 6 partitions | consumer throughput |
| CL / CR | cluster3 | leader on n2; client's broker = / ≠ leader | routing cost (local vs remote) |
| C1 | cluster3 | RF3 ack all, 1 publisher, local | replicated latency |
| C2 / C2x2 | cluster3 | RF3 ack all, 6 partitions, 64 publishers | replicated throughput |
| C3 | cluster3 | RF3 ack all, 512KB | large records replicated |
| E1 | cluster3 | open loop, publish→consume latency | end-to-end latency |

Every producer result records per partition the leader and the broker the Go
client routes to (`routing`): the Go client routes by a hashring over
`stream:partition`, not to the leader. The producer serializes sends per
broker to work around go-liftbridge#129 (concurrent sends on one gRPC stream
deadlock). Open-loop latency is measured from the intended send time.
