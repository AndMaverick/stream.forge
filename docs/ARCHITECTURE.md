# Architecture

stream.forge is a distributed, replicated, partitioned log with a Kafka-like
model: topics split into partitions, producers that append, consumers and
consumer groups that read by offset, and a small stream processing library on
top. It is written in Go using only the standard library. This document
describes what is implemented and tested at this commit; limits are in
LIMITATIONS.md.

## Components

```
                         +-------------------+      +--------------------+
   producers ----------> |                   |      |  streams.Runner    |
   (client.Producer)     |  streamforged     |<-----|  (windows, state,  |
                         |  broker process   |      |  checkpoints)      |
   consumers <---------- |                   |      +--------------------+
   (client.Consumer)     +-------------------+
   sfctl (admin CLI)           ^   ^   ^
                               |   |   |  broker to broker: Raft messages,
                               v   v   v  same listener, cluster key
                         +-----------------------------+
                         | the other brokers (3 in the |
                         | tested configuration)       |
                         +-----------------------------+
```

| Package | Role |
|---|---|
| `cmd/streamforged` | the broker daemon: flags and environment, auth file, TLS files, JSON logs, graceful stop on SIGTERM |
| `cmd/sfctl` | administration and diagnostics: topics, produce, consume, offsets, lag, reassign, status, metadata, ping |
| `client` | Go client: admin calls, batching producer (compression, idempotence, buffer limit), consumer (standalone or group) |
| `streams` | stream processing library: stages, tumbling, sliding and session windows, aggregators, watermarks, late events, checkpointed runner |
| `internal/node` | TCP server, peer transport, the event loop, optional TLS, ACL enforcement, HTTP health and metrics |
| `internal/cluster` | the broker core: replicated metadata, partition replicas, consumer groups, assignors, overload protection |
| `internal/raft` | Raft consensus as a deterministic state machine with a write-ahead log |
| `internal/seglog` | segmented, checksummed, append-only partition log with retention and compaction |
| `internal/record` | the record batch format used on disk and on the wire |
| `internal/wire` | frames, handshake, ACLs, request and response codecs |
| `internal/vfs` | filesystem abstraction: the OS, and an in-memory filesystem with a crash model |
| `internal/simnet`, `internal/sim` | deterministic network and clock; cluster simulator with a fault schedule and invariant checkers |
| `internal/resource` | memory accountant, token bucket, bounded queue, load shedding |
| `internal/codec`, `internal/tlsutil`, `internal/proctest` | binary reader and writer; PEM to `tls.Config`; real-process cluster harness for tests and benchmarks |

## Replication

Every partition is a Raft group made of its replicas (replication factor N;
the tested factors are 1 and 3). The Raft log carries produced record batches.
The partition's segmented log is the state machine: an entry is appended to it
only when Raft commits it. The leader of the Raft group is the partition leader;
producers and consumers talk to it.

All brokers also form one metadata Raft group. Its state machine holds topics and
their partition replica sets, consumer groups and their members and generations,
committed offsets, and the producer id counter. The leader of that group is the
controller; create-topic, reassign, group and offset-commit requests go to it.

```
 client                 partition leader (broker 1)        followers (2, 3)
   | produce(batch)            |                                  |
   |-------------------------->| propose entry to the partition   |
   |                           | Raft group; fsync own WAL        |
   |                           |--------- AppendEntries --------->| fsync, ack
   |                           |<--------------------------------|
   |                           | majority: commit, apply = append |
   |                           | to the segment log               |
   |<--- ack(base offset) -----|                                  |
```

`acks=all` replies after the entry is committed by a majority and applied;
`acks=leader` replies once the leader has the entry in its Raft log;
`acks=none` replies at once. Only `acks=all` is a durability claim.

A follower that falls behind a compacted Raft log is caught up by a chunked
snapshot (the partition's segment data). Replica sets change with single-server
membership changes: `sfctl reassign` adds the new replicas as learners, promotes
them when they have caught up and removes the old ones.

## The broker is one thread

`cluster.Broker` has no goroutines or locks. `internal/node` owns one goroutine,
the event loop, which calls `Tick` every `-tick` (default 50 ms) and runs
closures posted to it. Per connection, a reader goroutine decodes frames and posts
requests; a writer goroutine writes the responses the loop queued. A connection
whose response queue fills is closed as a slow client, so a stalled client cannot
block the loop. See docs/adr/0003.

## Storage

Each partition replica has a directory with `raft/raft.wal` (the Raft write-ahead
log: hard state, entries, snapshot metadata) and `log/` (segments). Every record
batch carries a CRC-32C over all its bytes except the CRC itself. Opening a log
validates it, cuts a torn tail, and rebuilds an index that does not validate.
Retention (age and size) deletes whole segments; compaction (topics with
`-compact`) keeps the latest record per key and removes tombstones after
`DeleteRetentionMs`. A periodic scrub rereads closed segments; damage stops that
replica (`degraded` or `offline` in status) so that it is not served and can be
repaired from another replica. Layouts: docs/ON_DISK_FORMAT.md.

## Consumer groups

The group coordinator is part of the metadata state machine, so group state is
replicated and survives controller failover. A member joins with its topics and a
session timeout; the group's generation increases on every membership change
and assignments are computed by a pure function (`range`, `roundrobin` or
`sticky`). Heartbeats carry the generation; a member that misses its session
timeout is expired and the group rebalances. Offset commits carry the generation
and are rejected when stale (`illegal_generation`, surfaced by the client as
`ErrRebalanced`).

## Overload protection

A memory accountant bounds the produce bytes accepted but not yet resolved
(`-max-pending-bytes`, default 256 MiB) and a per-partition pending limit; above a
soft fraction the broker sheds load (`overloaded`, retriable) before it reaches the
hard limit. An optional per client-id token bucket (`-produce-bytes-per-sec`)
returns `throttled` with a back-off hint. Frames are bounded, connections are
bounded and handshakes time out.

## Streams library

```
 topic(s) --> consumer --> Processor.Process --> Windower (state) --+
                 ^                    |                           | Advance(watermark)
                 |                    v                           v
           seek on restore     WatermarkTracker            Emit --> idempotent producer --> result topic
                 ^                                                         |
                 +----------- checkpoint record (compacted topic) <--------+
                             offsets + tracker + window state, written after output is flushed
```

Details are in ADR 0008 and docs/API.md. Delivery of results is at least once;
state is not sharded; a job is one instance.

## Testing architecture

Safety is checked three ways: unit and directed tests per package; a deterministic
simulator that runs whole clusters under injected faults and checks global
invariants after every step; and real processes (`test/e2e`) killed with SIGKILL
and restarted. See docs/TESTING.md.
