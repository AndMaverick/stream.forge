# ADR 0008: Stream jobs checkpoint to a compacted topic and run as a single instance

Status: accepted.

## Decision

A `streams.Runner` reads all partitions of its source topics, applies a
processor, writes results with an idempotent producer, and checkpoints. A
checkpoint (1) flushes all output, (2) snapshots the processor state, (3) writes
one record (key = job name) holding the processed offsets, the watermark state
and the processor state to a compacted single-partition topic, and (4) commits
the offsets to the job's consumer group. Recovery reads the newest checkpoint and
seeks to its offsets.

## Consequences

- Output written between the last checkpoint and a crash is written again after
  recovery: results are at-least-once. Results carry deterministic keys (key and
  window bounds) so that a compacted result topic converges to one value per
  window.
- A job is one instance. State is not sharded and there is no rebalancing of
  state between instances; running two instances of one job is unsupported.
- The checkpoint record holds all state, so state size is bounded by the maximum
  message size of the cluster (1 MiB per message by default in the producer).
- A processing error ends the run without a final checkpoint; the last good
  checkpoint stays authoritative.
