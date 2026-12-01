# ADR 0009: fsync before sending, no unsafe fast mode

Status: accepted.

## Decision

Raft persists (fsyncs) new log entries and state before it sends the messages
that depend on them. There is no configuration that turns this off.

## Consequences

- Throughput on slow or shared disks is bounded by fsync latency; the benchmark
  numbers in docs/BENCHMARKS.md are measured with this policy and should be read
  with the recorded filesystem and load in mind.
- The design intent is that a crash of a minority of brokers loses no
  acknowledged `acks=all` record. This is tested by simulation (torn writes and
  crashes with the vfs crash model) and by SIGKILL of broker processes, which does
  not test power loss of real hardware. Disks that lie about fsync are not covered.
