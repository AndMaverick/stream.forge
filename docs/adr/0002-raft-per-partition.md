# ADR 0002: One Raft group per partition, plus a metadata group

Status: accepted.

## Context

A partition needs a replicated, ordered log with automatic leader election and a
clear answer to "what was acknowledged". Alternatives considered: primary/backup
with an in-sync replica set and an external coordinator, or a single Raft group
for the whole cluster.

## Decision

- Every partition replica set is its own Raft group (`internal/raft`). The Raft
  log carries produced batches; the state machine is the partition's segmented log
  (`internal/seglog`). Only committed entries are applied to the segment log, so
  the segment log never needs truncation for divergence.
- All brokers also form one metadata Raft group. Its state machine (`cluster.Meta`)
  holds topics, partition replica sets, consumer groups, committed offsets and the
  producer id counter. The leader of the metadata group is the controller.
- Raft implemented: randomised election timeouts, pre-vote, check-quorum leader
  lease, conflict backtracking, commit of current-term entries only, single-server
  membership changes (voters and learners), leader transfer, snapshots with
  chunked transfer.
- `acks=all` is answered after the entry is committed by a majority and applied.

## Consequences

- Safety does not depend on an external coordinator or on wall clocks.
- Many partitions mean many Raft groups on one event loop; heartbeats are per
  group. Throughput scaling with partition count is unmeasured beyond the
  3-partition benchmarks in docs/BENCHMARKS.md.
- Data is written twice on a replica: once to the Raft WAL, once to the segment
  log. This costs disk bandwidth and is a deliberate simplicity trade.
- Metadata group membership is the static broker list (see LIMITATIONS.md).
