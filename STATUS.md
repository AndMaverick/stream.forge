# stream.forge status checkpoint

Newly developed software, Go standard library only (go 1.24, no third-party modules). Private repository. This file records the state of the tree at a stopping point. Nothing here is a claim of production use.

## Measured at this commit

- Tests: 130 top-level test functions plus 6 fuzz targets (seed corpus only in the normal run), 0 failing (`go test -p 1 -count=1 ./...`, about 70 s wall time on 2 CPUs). `go vet ./...` and `gofmt -l .` are clean. No em dash in any file.
- Test functions per package: cluster 39, raft 16, seglog 15, node 10, record 9, sim 8, vfs 8, wire 8, codec 6, simnet 6, resource 5, client 0 (see partial).
- Line coverage (`go test -cover`): cluster 84.0%, codec 97.4%, node 81.7%, raft 84.9%, record 83.0%, resource 88.0%, seglog 79.0%, sim 86.8%, simnet 100%, vfs 70.1%, wire 97.2%. The `client` package has no tests of its own; it is exercised only through `internal/node` tests, and its coverage is unmeasured. Branch coverage: unmeasured.
- Race detector: not run. Benchmarks: none run, no numbers exist. Docker and CI files: not written. Fuzz runs beyond seed corpora: not repeated since the earlier 15 s runs of `record.FuzzDecode` and `seglog.FuzzOpenArbitrarySegment`; `wire.FuzzDecoders` seed corpus only.

## Implemented and verified by tests

- `internal/vfs`, `internal/record`, `internal/seglog`, `internal/raft`, `internal/simnet`, `internal/resource`, `internal/codec`: as before, now with direct tests.
- `internal/cluster`: broker core with replicated metadata group and per-partition Raft groups. Directed tests cover produce validation and acks, idempotence, long-poll fetch, list offsets, topic creation errors, rate limit, load shedding, group lifecycle, fencing and expiry, reassignment, snapshot catch-up, disk full, corruption and repair, retention and compaction, restart recovery.
- `internal/sim`: deterministic cluster simulation with workloads (plain and idempotent producers, readers, group consumers), a global invariant checker (no acknowledged record lost, no divergence, offsets and terms monotonic, group fencing, assignment validity, delivery claims), a seeded nemesis (crash with torn writes, partitions, loss, duplication, delay, clock skew, disk full, segment corruption, reassignment, consumer kill and pause), operator repair, and a determinism test (same seed, same trace digest). `SF_SIM_SEEDS` raises the seed count.
- `internal/wire`: length-prefixed frames, HMAC-SHA256 challenge-response with mutual proof, per-user ACLs with prefix patterns, all request and response codecs with truncation and trailing-byte rejection, fuzz target.
- `internal/node`: TCP server and peer transport over a single-threaded event loop, optional TLS, ACL enforcement per API, slow-client disconnect, malformed-traffic rejection, refusal to start without auth unless anonymous mode is explicit, HTTP `/healthz`, `/readyz`, `/metrics`, graceful stop. Tests run real TCP clusters of 1 and 3 brokers (auth, ACL denial, TLS with a generated certificate, failover of a partition leader while producing, restart recovery, consumer group split and rejoin, slow client, HTTP endpoints).

## Defects found and fixed (each with a regression test or permanent invariant)

Raft conf-change replay by a joining replica; batch CRC not covering the base offset; reassignment orphaning a partition mid-flight; degraded replica thrashing leadership; dormant segment corruption (now scrubbed); `OffsetForTime` missing batches after the last sparse index entry; a restarted or lagging broker answering `unknown_topic` from stale metadata (now `unavailable` until its metadata copy is current).

## Partial

- `client/`: admin (create topic, reassign, status, ping, metadata, list offsets), producer (per-partition batching, linger, flate compression, retries with fixed bytes, idempotence with producer id and sequences, buffer limit with block or reject, flush, close) and consumer (standalone and group, heartbeat, rejoin on generation change, committed or StartFrom start, pause and resume, seek, commit, offset reset). It compiles and works in the node tests, but has no dedicated unit tests, no consumer rebalance listener tests, and no test of retry exhaustion or out-of-order-sequence recovery.

## Not started

`cmd/streamforged` and `cmd/sfctl` binaries (the node package is complete; there is no main yet), real SIGKILL process test, `streams/` library, race detector runs, `bench/` and `tools/measure`, Dockerfile, docker-compose, CI workflow, NOTICE.md, dependency inventory, all documents (README, ARCHITECTURE, DEVELOPMENT, OPERATIONS, SECURITY, TESTING, BENCHMARKS, LIMITATIONS, CHANGELOG, ADRs, protocol and on-disk format docs), DOSSIER.md.

## Known gaps and risks

- No exactly-once claim anywhere. Idempotent producers dedupe a retried batch only while the broker holds that producer's state (it keeps the last batch per producer per partition) and the producer process lives.
- Raft sync policy is always fsync-before-send; there is no unsafe fast mode.
- Metadata group membership is the static broker list; adding brokers is not implemented. Topic deletion and producer-state expiry are not implemented.
- Repair of a corrupted replica is an operator action (reassign away and back).
- Node tests use wall-clock timing and may be slow or flaky on a heavily loaded machine; no repeated-run flakiness measurement has been made.

## Next steps in order

1. `cmd/streamforged` (flags and config, auth file, TLS files, slog JSON logs, SIGTERM graceful stop; refuse to start without auth unless an explicit insecure flag is given) and `cmd/sfctl` (topics, produce, consume, groups, offsets, reassign, status).
2. Unit tests for `client/` (retry, idempotent recovery, buffer limits, consumer rebalance and seek); integration test that builds the binary and SIGKILLs a broker mid-write, then checks every acknowledged record.
3. `streams/`: filter and map, event and processing time, tumbling, sliding and session windows, watermarks, late events, checkpointed state, joins, dead letter, replay.
4. `go test -race -p 1 ./...`; `bench/` harness with results JSON including the environment; `tools/measure`; a script automating the manual mutation checks.
5. Documents, ADRs, NOTICE.md, Dockerfile, docker-compose.yml, CI workflow, dependency inventory, DOSSIER.md.

## How to run

```
go build ./... && go vet ./...
go test -p 1 -count=1 ./...                     # full suite
go test -p 1 -count=1 ./internal/node           # real TCP clusters
SF_SIM_SEEDS=200 go test -p 1 ./internal/sim    # more simulation seeds
go test -cover ./internal/...                   # line coverage
go test -run xxx -fuzz FuzzDecoders -fuzztime 15s ./internal/wire
```

A failing simulation is reproduced by its seed. The simulator is `internal/sim` (`sim.NewWorld`, `Scenario.Run`).
