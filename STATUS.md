# stream.forge status checkpoint

Newly developed software, Go standard library only (go 1.24, no third-party modules). Private repository, proprietary. This file records the state of the tree at a stopping point. Nothing here is a claim of production use; there has been none.

## Measured at this commit (2026-12-02, `tools/measure.sh`)

- Source: 43 files, 16,987 lines (14,647 code lines), 213 functions, 593 methods, 198 types, in 20 packages (includes `bench/sfbench` and `tools/measure`).
- Tests: 24 files, 8,256 lines (7,680 code lines), 188 test functions and 6 fuzz targets. All packages pass with `go test -p 1 -count=1 ./...`. `go build`, `go vet`, `gofmt -l` clean. No em dash in any file. `go.mod` has no dependencies.
- Statement coverage (`go test -cover`): client 86.7, cmd/sfctl 85.6, cmd/streamforged 94.1, cluster 84.1, codec 97.4, node 81.7, raft 84.9, record 83.0, resource 88.0, seglog 79.0, sim 86.8, simnet 100, tlsutil 96.9, vfs 70.1, wire 97.2, streams 88.8. The end-to-end package has no statements of its own (real processes). Branch coverage: not measured (toolchain does not report it).
- Race detector, whole tree (`go test -race -p 1 -count=1 ./...`, 6m34s, load 2 to 4) at 767d1fa, the last commit that changed Go code: every package passes, no data race. Later commits change documents and the systemd unit only. Round IV independent review: docs/REVIEW.md (7 defects confirmed and fixed, 1 critical, 2 high, 2 medium, 2 low); simulation with `SF_SIM_SEEDS=200` passes; this STATUS keeps the Round III coverage and benchmark figures, which were not remeasured.
- Fuzz, 15 s each: six targets, 465k to 1.1M executions each, no crash. Short runs only.
- Flakiness: e2e passed 3 of 3 consecutive runs after the last fix; no larger repetition made.
- Benchmarks (single 300,000 message run, 3 broker processes on 2 shared vCPUs, load 3 to 5, fsync before ack): produce rf3 acks=all 1 KiB 30k msg/s (1 producer), 36k (4 producers); 100 B x4 236k msg/s; consume 347k msg/s; commit latency p50 1.94 ms, p99 3.21 ms; end to end p50 2.07 ms; leader SIGKILL first acked write after 631 ms; whole cluster SIGKILL restart ready in 1,049 ms, first fetch 1,993 ms. Details and the 60k run: docs/BENCHMARKS.md, `bench/results/`.

## Verification added after the review (2026-12-02)

- `go build ./... && go vet ./...` clean, `gofmt -l .` empty. Targeted tests for the fixed defects and `TestReadmeThreeBrokerQuickStart` pass (list in docs/EVOLUTION.md section 5.1). The whole race suite was not rerun; no Go code changed.
- Backward compatibility (`tools/compatcheck.sh`): a segment log written by ba60d5f is rejected by the current code (checksum mismatch on the first batch; default recovery empties the log). Recorded as an open item, not fixed. See docs/EVOLUTION.md.
- Defect index, architectural evolution and open problems: docs/EVOLUTION.md.

## Implemented and verified

- Storage, Raft, broker core, deterministic simulation, wire protocol and auth, node server (as in earlier rounds, still passing).
- `cmd/streamforged` daemon and `cmd/sfctl` admin CLI, `internal/tlsutil`, tested.
- `client/` with dedicated tests: proxy fault injection, retry and idempotence, buffer limits, delivery timeout, groups, seek and pause, topic metadata cache, controller confirmation of unknown topics.
- `streams/`: tumbling, sliding and session windows, aggregation, watermarks with idle handling, late events and dead letter topic, checkpointed runner with restore, replay and backpressure. Single instance per job.
- Real process tests (`test/e2e`, `internal/proctest`): SIGKILL of a leader mid-write, SIGKILL of the whole cluster, rolling SIGKILL, graceful SIGTERM, and the full producer to 3 process cluster to consumer path, verifying every acknowledged record.
- Packaging and docs: Dockerfile, docker-compose.yml, systemd unit, CI workflow, CycloneDX SBOM, NOTICE.md, README, CHANGELOG, DOSSIER.md, docs/ (ARCHITECTURE, PROTOCOL, ON_DISK_FORMAT, API, DEPLOYMENT, OPERATIONS, TROUBLESHOOTING, SECURITY, LIMITATIONS, DEVELOPMENT, TESTING, BENCHMARKS, adr/0001 to 0010).

## Defects found and fixed this round (each with a regression test)

Lost `acks=leader` acknowledgement on a single replica; fresh broker answering final `unknown_topic`; read-after-create `unknown_topic` from a lagging metadata follower (client now asks the controller); per-batch metadata fetches in the client; a wall-clock limit in the slow-client test; streams watermark and checkpoint offset errors. Earlier rounds are listed in DOSSIER.md.

## Not verified or not done

- Docker image never built (no Docker daemon here); compose file and CI workflow parse as YAML but were never run. `staticcheck` and `govulncheck` could not be installed (egress policy); `go vet` and `gofmt -s` are clean.
- `tools/localcluster.sh` and both README quick starts were run for real in Round IV and are covered by `test/scripts`.
- Simulation with more than the default seeds not run this round. Merged coverage (`COVER_MERGED=1`) not run. No static analysis beyond `go vet`. No external security review. Benchmarks are single runs.
- `measurements/` holds the output of the last `tools/measure.sh` run.

## Known gaps and risks

- No exactly-once claim. Idempotence is bounded by broker producer state and producer process life.
- Metadata membership is the static broker list; no topic deletion; no producer state expiry. Repair of a corrupted replica is an operator action.
- Server tests use wall-clock timing and are slow on a loaded machine.

## Next steps in order

2. Build the Docker image and run the compose stack where a Docker daemon exists.
3. Longer fuzz runs; a repeat of the e2e package 20 times to measure flakiness.
4. Repeat the benchmarks on a quiet machine and record repeat runs.

## How to run

```
go build ./... && go vet ./...
go test -p 1 -count=1 ./...                      # full suite (several minutes, starts real processes)
go test -race -p 1 -count=1 ./client ./streams ./test/e2e
SF_SIM_SEEDS=200 go test -p 1 ./internal/sim
tools/measure.sh                                 # all numbers above, into measurements/
go run ./bench/sfbench -messages 300000 -out bench/results/my-run.json
go test ./internal/wire -run '^$' -fuzz FuzzDecoders -fuzztime 15s
```
