# stream.forge status checkpoint

Newly developed software, Go standard library only (go 1.24, no third-party modules). Private repository. This file records the state of the tree at an early stopping point. Nothing here is a claim of production use.

## Measured at this commit

- Tests: 63 passing test and fuzz-seed cases, 0 failing (`go test -count=1 -v ./...`).
- Line coverage (`go test -cover ./internal/...`): raft 84.8%, record 82.9%, resource 88.0%, seglog 78.8%, vfs 70.1%, cluster 40.5% (one smoke test only), codec/sim/simnet 0.0% (no direct tests yet). Branch coverage: unmeasured.
- Source lines: about 7,600 application, about 2,000 test (`find . -name '*.go'` split by `_test.go`).
- Race detector: not run yet. Benchmarks: none run, no numbers exist. Docker and CI files: not written, docker not run.
- Fuzzing run so far: 15 s each on `record.FuzzDecode` and `seglog.FuzzOpenArbitrarySegment`, no failures. `raft.FuzzUnmarshalMessage` has seed corpus only.

## Implemented and verified by tests

- `internal/vfs`: OS filesystem and an in-memory filesystem with a crash model (unsynced data lost or torn, unsynced directory entries lost, stale handles invalidated), disk-full limit with partial writes, injected hooks, byte corruption.
- `internal/record`: checksummed batch format (CRC-32C over header and payload), flate and gzip, nil versus empty values, offset assignment in place, bounded decompression. Every payload bit flip detected (test), fuzz target.
- `internal/seglog`: segmented log, sparse offset and time index, roll, retention by size and age, key compaction with tombstone expiry and atomic per-segment swap, torn-tail and mid-log corruption recovery, disk-full rollback, truncate and reset, idempotent-producer state recovery, scrub. Crash prefix property (200 seeds), compaction crash test (60 seeds), model-based random operations (40 seeds).
- `internal/raft`: Raft with pre-vote, check-quorum lease, WAL with torn-tail recovery, conflict backtracking, single-server membership change with learners, leader transfer, log compaction and chunked snapshot transfer. Simulation tests check election safety, log matching, leader completeness and state machine safety under drops, duplication, reordering, partitions and crash restarts (25 + 15 + 10 seeds by default, `SF_SIM_SEEDS=200` also passed). A manual mutation (vote without the log up-to-date check) was caught by the leader-completeness checker; that mutation check is not an automated test.
- `internal/simnet`: deterministic network and virtual clock (used by the raft tests).
- `internal/resource`: memory accountant, token bucket, bounded queue, load-shedding policy, with unit tests.

## Written, compiles, only smoke tested

- `internal/cluster`: broker core (replicated metadata group, per-partition Raft groups whose state machine is the segmented log, produce with acks none/leader/all, idempotent-producer dedupe, fetch with long poll, list offsets, consumer groups with range/roundrobin/sticky assignors and generation-fenced offset commits, reassignment driver, snapshot hooks, degraded-replica detection, fail-stop and recovery). One smoke test (3 brokers, create topic, produce, fetch, replicas converge) passes. Group coordination, reassignment, failover, snapshot catch-up, disk-full and corruption paths have no tests yet.
- `internal/sim/cluster.go`: cluster harness (kill, restart, RPC with latency and drops, waiters). No workload generators or global invariant checkers yet.

## Not started

Wire protocol and auth, TCP server and peer transport, health/metrics endpoints, structured-log wiring, server and CLI binaries, Go client package, stream processing library (`streams/`), cluster simulation workloads and invariant checkers (no committed record lost, no divergence, group assignment validity, delivery claims), SIGKILL process test, benchmarks under `bench/`, `tools/measure`, Dockerfile, docker-compose, CI workflow, NOTICE.md, all documents other than this file (README, ARCHITECTURE, DEVELOPMENT, OPERATIONS, SECURITY, TESTING, BENCHMARKS, LIMITATIONS, CHANGELOG, ADRs, protocol and on-disk format docs), DOSSIER.md.

## Known gaps and risks in what exists

- Delivery semantics are not yet verified end to end; no exactly-once claim is made anywhere.
- Raft sync policy is always fsync-before-send; there is no unsafe fast mode yet.
- Metadata group membership is the static broker list; adding brokers to the cluster is not implemented.
- Topic deletion is not implemented. Producer-state expiry is not implemented.
- Corrupted closed segments on a replica mark it degraded (excluded from serving, repaired by reassigning away and back); this path is untested.

## Next steps in order

1. Cluster simulation: workloads (idempotent and plain producers, standalone and group consumers) and invariant checkers in `internal/sim`; fault schedule with kills, partitions, drops, delays, duplication, disk full, corruption, reassignment; determinism test (same seed, same trace). Fix defects found, each with a regression test.
2. Direct tests for `internal/cluster` (assignors, meta commands, group fencing, reassignment, snapshot catch-up) and `internal/codec`; raise coverage toward 85%.
3. `internal/wire` (framing, codec, HMAC challenge auth, optional TLS, ACLs, fuzz), `internal/node` (TCP server, peer transport, HTTP health/ready/metrics, slog, graceful shutdown), `cmd/streamforged`, `cmd/sfctl`, `client/`.
4. Integration tests including SIGKILL of a real broker process mid-write.
5. `streams/`: filter/map, event and processing time, tumbling/sliding/session windows, watermarks, late events, checkpointed state, joins, dead letter, replay.
6. `bench/` harness and results JSON with environment; `tools/measure`.
7. Documents, ADRs, NOTICE.md, Dockerfile, docker-compose.yml, CI workflow, DOSSIER.md; race run and full-suite acceptance run.

## How to run

```
go build ./... && go vet ./...
go test -count=1 ./...                         # full suite
go test -count=1 ./internal/raft               # consensus simulation
SF_SIM_SEEDS=200 go test ./internal/raft       # more random fault seeds
go test -cover ./internal/...                  # line coverage
go test -run xxx -fuzz FuzzDecode -fuzztime 15s ./internal/record
```

The cluster simulator is `internal/sim` (`sim.NewCluster`, `Kill`, `Restart`, `RPC`, `Run`); see `internal/cluster/cluster_smoke_test.go` for a minimal use. A failing simulation is reproduced by its seed.
