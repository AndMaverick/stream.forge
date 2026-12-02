# Known limitations

Stated so that a reviewer does not have to find them. Each is a property of the
current code, not a plan.

## Delivery and correctness boundaries

- No exactly-once claim. Producers retry; without idempotence a retried batch can
  be stored twice. Idempotence covers retries by one producer process while the
  broker holds its state: a restarted producer gets a new id. Broker side producer
  state is kept per producer per partition (the last batch only) and is never
  expired.
- `acks=leader` and `acks=none` can lose acknowledged records. Only `acks=all` is
  a durability claim.
- Stream jobs deliver results at least once, run as a single instance, and keep all
  window state in memory and in one checkpoint record (so state is limited to well
  under the 1 MiB default producer message limit, unless `MaxMessageBytes` and the
  broker frame limits are raised). No joins, no state sharding, no exactly-once
  sinks. `Windower.Advance` scans all open windows when anything is due.

## Cluster operation

- The set of brokers is fixed by `-peers`. Brokers cannot be added to or removed
  from a running cluster. Partition replicas can be moved among the existing brokers.
- No topic deletion, no change of partition count or retention after creation.
- No rack awareness; replica placement is by the assignor in `internal/cluster`.
- Repair of a damaged replica is an operator action (reassign away and back).
- Credentials, certificates and the auth file are read at start; changing them needs
  a rolling restart.
- A job's checkpoint topic and any internal topic are ordinary topics.

## Found in independent review, not changed

Listed in docs/REVIEW.md under accepted limitations: shutdown bounded by the
supervisor, offset fetch from the controller's local state, producer state rebuilt
from retained segments, consumer position after an expired session, WAL replay stops
at the first bad record.

## Performance boundaries

- One event loop per broker: protocol work uses one core per broker. Raft fsync
  policy is always fsync-before-send, with no faster unsafe mode, so throughput is
  bounded by the disk's sync latency and by the number of Raft groups per broker.
- Data is written twice per replica (Raft WAL, then segment log).
- Benchmarks (docs/BENCHMARKS.md) ran on a 2 CPU shared machine with all processes
  on one host. They say nothing about multi-host latency, large clusters, many
  partitions, large messages, or sustained days-long operation.

## Testing boundaries

- Not run: Docker image build and container start (no container daemon on the build
  machine), multi-host tests, power-loss tests of real hardware, soak tests longer
  than minutes, branch coverage measurement, long fuzz campaigns beyond those
  recorded in docs/TESTING.md, external security review.
- Node and end-to-end tests use wall-clock timing and may be slow or flaky on a
  heavily loaded machine; a repeated-run flakiness measurement is recorded in
  docs/TESTING.md only where one was made.
- Metrics are counters and gauges only; there are no latency histograms in
  `/metrics`.
