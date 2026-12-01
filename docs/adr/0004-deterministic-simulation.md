# ADR 0004: Deterministic simulation with a crash and fault model

Status: accepted.

## Context

The interesting failures (torn writes, partitions, reordered and duplicated
messages, disks that fill, bit rot) are rare in real clusters and impossible to
repeat.

## Decision

All durable code writes through `internal/vfs`. `vfs.Mem` models what a crash
keeps (synced bytes, and an arbitrary prefix of unsynced bytes, including torn
writes) and injects faults (disk full, corruption). `internal/simnet` is a
discrete event network and clock whose behaviour is a function of the seed.
`internal/sim` builds whole clusters on them, runs workloads under a seeded
nemesis, and checks global invariants after every step: no acknowledged record
lost, no divergence between replicas, monotonic offsets and terms, group
generation fencing, valid assignments. A failing seed reproduces exactly, and a
determinism test checks that one seed gives one trace digest.

## Consequences

- Real-process tests (`test/e2e`) complement simulation: they cover the OS, TCP,
  signals and real fsync, which the simulator does not model.
- The simulator checks safety. Performance and liveness under real timing are
  checked only by the end-to-end tests and benchmarks.
- `SF_SIM_SEEDS=N` raises the number of seeds; the default run uses a small set.
