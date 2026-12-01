# Operations runbook

Commands assume `SF_BROKERS`, `SF_USER` and `SF_SECRET` (or `-secret-file`) are
set for `sfctl`, as in docs/API.md.

## What to watch

Scrape `/metrics` of every broker. The signals that matter:

| Metric | Healthy | Meaning when it is not |
|---|---|---|
| `/readyz` status | 200 | no controller is known, or a local replica is `degraded` or `offline` (the body says which) |
| `/healthz` status | 200 | the event loop does not answer within a second: a stuck or overloaded broker, restart it |
| `streamforge_is_controller` | exactly one broker has 1 | none: the metadata group has no leader (lost majority); two: a split, should resolve in seconds |
| `streamforge_partition_degraded`, `_offline` | 0 | a replica stopped serving after a storage error or detected corruption: see "Damaged replica" |
| `streamforge_partition_apply_lag` | near 0 | committed but not yet applied entries; a growing value means slow disk |
| `streamforge_pending_bytes` against `-max-pending-bytes` | well below | the broker is near load shedding (`overloaded` errors to producers) |
| `streamforge_slow_clients_closed_total` | 0 | consumers not draining responses |
| `streamforge_auth_failures_total`, `streamforge_forbidden_requests_total` | flat | credential problems or probing |
| `streamforge_event_loop_max_batch_ms` | small | long single batches of work on the loop |

`sfctl status ADDR` prints, per partition replica on that broker: role, term,
leader, commit and applied index, first and last offset, size, segment count and
flags. `sfctl metadata` shows leaders, replica sets and moves in progress.
`sfctl lag -group G -topic T` shows consumer lag.

## Routine procedures

**Create a topic**: `sfctl topics create NAME -partitions N -rf 3 [-retention-ms ...] [-compact]`.
Partitions, replication factor and retention cannot be changed afterwards.

**Rolling restart or upgrade**: for each broker in turn: `systemctl stop` (SIGTERM,
leadership is handed over), change, `systemctl start`, wait for `/readyz`, then
wait until `sfctl status` on it shows each partition's commit equal to applied
and the same log end as the leader. Never take down a second broker before the
first is caught up: a majority must always be alive and caught up.

**Move a partition**: `sfctl reassign -topic T -partition P -to 1,2,3`. The move
runs in the background (new replicas join as learners, are promoted once caught up,
old ones removed); `sfctl metadata T` shows `moving to` until it finishes. One
reassignment per partition at a time (`in_progress` otherwise).

**Add capacity**: not supported (ADR 0010). Move partitions among existing
brokers with `reassign`.

**Backup**: there is no tested backup or restore procedure. The durable copy of the
data is the replicas; replication factor 3 across failure domains is the protection
this product offers. Copying a running broker's data directory is not a consistent
backup.

**Retention and compaction**: set per topic at creation; whole segments are deleted
by age or size, and compaction keeps the latest record per key. They run in the
background at the broker's maintenance interval (30 s).

## Failure handling

| Event | What happens | What to do |
|---|---|---|
| One broker killed or crashed | partitions it led elect new leaders; producers retry and succeed (tested: acknowledged writes continue within about a second on the benchmark machine, docs/BENCHMARKS.md) | restart it; it recovers from its own disk and catches up |
| All brokers killed | on restart each recovers from disk; the cluster is serving once a majority is up | start all; no action needed. Tested with SIGKILL of three brokers |
| Majority lost | no writes, no new group joins; reads of partitions whose leader survived may continue only while that leader's lease holds | restore a majority; do not wipe data directories |
| Disk full on a broker | writes to affected replicas fail with `storage` (retriable); the broker stays up | free space; the replica resumes (tested in `internal/cluster`) |
| Damaged replica | the scrub or a read detects a bad checksum: the replica is `degraded` or `offline` and not served; the other replicas serve | "Damaged replica" below |
| Producer gets `overloaded` or `throttled` | load shedding or rate limit, retried by the client with back-off | reduce load or raise `-max-pending-bytes` / the rate limit |
| Consumer group keeps rebalancing | a member misses heartbeats longer than its session timeout (default 10 s) | find the stalled consumer (long GC, blocked handler); raise `SessionTimeout` |

### Damaged replica

1. `sfctl status BROKER` and the log line `partition degraded` or `replica failed`
   identify the partition and broker.
2. Move the replica away: `sfctl reassign -topic T -partition P -to <set without that broker>`; wait
   until `sfctl metadata T` shows the move finished.
3. Move it back with a second `reassign`; the new replica is built from the leader
   by snapshot transfer. The damaged files stay on the old broker's disk until you
   remove them; keep them if the cause is being investigated.

This procedure is covered by the corruption and repair scenarios in
`internal/cluster` and `internal/sim`, not by a multi-process test.

## Logs

JSON on stderr by default (`-log-format text` for humans). Useful messages:
`broker started`, `broker stopping`, `partition degraded`, `replica failed`,
authentication failures, slow client disconnects. `-log-level debug` is chatty.
