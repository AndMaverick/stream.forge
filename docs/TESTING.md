# Testing

How the product is tested, what the tests found, and the recorded results.
Numbers were produced by `tools/measure.sh` and the commands shown; where a check
was not run it says so.

## Layers

1. **Unit and directed tests** beside each package: encoding round trips and
   truncation cases, storage recovery after torn writes and corruption, Raft safety
   and liveness cases, broker behaviours (acks, idempotence, long-poll fetch, groups,
   fencing, reassignment, snapshots, disk full, retention, compaction, restart), ACL
   rules, CLI behaviour (`cmd/sfctl`, `cmd/streamforged`).
2. **Deterministic simulation** (`internal/sim`, ADR 0004): whole clusters under a
   seeded nemesis (crashes with torn writes, partitions, loss, duplication, delay,
   clock skew, disk full, segment corruption, reassignment, consumer kill and pause)
   with global invariants checked after every step: no acknowledged record lost,
   no divergence, monotonic offsets and terms, group fencing, valid assignments,
   delivery claims. Same seed, same trace.
3. **Real TCP clusters in process** (`internal/node`, `client`, `streams`): 1 and 3
   brokers, auth, ACL denial, TLS with a generated certificate, failover while
   producing, restart recovery, group rebalance, slow clients, malformed traffic,
   HTTP endpoints. `client/client_test.go` puts a frame level fault injecting proxy
   between client and broker (drop a response and cut the connection, stall, swallow)
   to test retry, idempotence, buffer limits and delivery timeouts.
4. **Real processes** (`test/e2e`, harness `internal/proctest`): three separate
   `streamforged` processes with authentication. `TestSIGKILLLeaderMidWrite` kills the
   leader of a partition with SIGKILL while a producer writes, keeps writing through
   the failover, restarts the broker over its data and verifies that every
   acknowledged message is present at the offset it was acknowledged at, with no gaps
   and no reordering, and that the restarted replicas converge to the same log end.
   `TestSIGKILLWholeCluster` kills all three brokers. `TestRollingSIGKILL` kills and
   restarts each broker in turn under continuous writes. `TestGracefulStopKeepsData`
   uses SIGTERM. `TestProducerToClusterToConsumer` is the complete path: producer,
   three broker processes, consumer group with two members and commits, and a
   verification of the stored log.
5. **Fuzz targets** with seed corpora in the normal run: `wire.FuzzDecoders`,
   `record.FuzzDecode`, `seglog.FuzzOpenArbitrarySegment`, `codec.FuzzReader`,
   `raft.FuzzUnmarshalMessage`, `cluster.FuzzUnmarshalCommand`.
6. **Race detector**: `go test -race -p 1 ./...`; the end-to-end tests then run
   race-instrumented broker processes (`race_test.go` sets the build tag path in
   `proctest.Binary`).

## Method notes

- Tests use `-p 1` and real time for the server tests; they are slow on a loaded
  machine. Thresholds that are wall-clock assertions are generous (documented where
  they were widened).
- The end-to-end checks assert on acknowledged writes, not on sent writes: a message
  whose delivery failed has an unknown fate and is allowed to be present or absent;
  an acknowledged message must be present exactly where it was acknowledged.
- Duplicates are allowed for retried non-idempotent batches (at least once), and the
  tests count them instead of ignoring them (zero were observed in the SIGKILL runs).

## Recorded results

Run on 2026-12-02 with `tools/measure.sh` (`go test -p 1 -count=1 -cover ./...`) on a
2 CPU virtual machine shared with other jobs (load average 2.5 to 5 during the runs).

- Build, `go vet ./...`, `gofmt -l .`: clean. No em dash in any file. `go.mod` has no
  dependencies.
- Test functions: 188 (plus 6 fuzz targets). All packages pass.
- The end-to-end package was run three times in a row after the last fix: three passes.
- Race detector (`go test -race -p 1 -count=1`) on `./client ./streams ./internal/cluster
  ./internal/node ./test/e2e ./cmd/...` after the last code change: all pass, no data race
  reported. An earlier race run over the whole tree found no data race; its only failures
  were two wall-clock assertions in `internal/node`, fixed (see Defects). The whole tree
  was not re-run under the race detector after the final change; only the packages listed.
- Fuzz, 15 s each, one at a time: `codec.FuzzReader` 1,108,654 executions;
  `raft.FuzzUnmarshalMessage` 710,207; `record.FuzzDecode` 785,192;
  `seglog.FuzzOpenArbitrarySegment` 464,832; `wire.FuzzDecoders` 564,737;
  `cluster.FuzzUnmarshalCommand` 659,875. No crash, no new failing input. These are short
  runs, not a long fuzzing campaign.
- Simulation: default seed count in the normal run; `SF_SIM_SEEDS` raises it. Larger
  seed counts were not run in this round.

## Coverage (line, statement based, from `go test -cover`)

| Package | Code lines | Functions | Methods | Types | Statement coverage % |
|---|---|---|---|---|---|
| bench/sfbench | 498 | 7 | 8 | 4 | n/a |
| client | 1731 | 5 | 80 | 25 | 86.7 |
| cmd/sfctl | 647 | 5 | 15 | 2 | 85.6 |
| cmd/streamforged | 215 | 9 | 0 | 0 | 94.1 |
| internal/cluster | 2638 | 25 | 107 | 43 | 84.1 |
| internal/codec | 131 | 1 | 26 | 2 | 97.4 |
| internal/node | 917 | 6 | 26 | 7 | 81.7 |
| internal/proctest | 297 | 5 | 13 | 2 | n/a |
| internal/raft | 1395 | 11 | 81 | 18 | 84.9 |
| internal/record | 408 | 11 | 8 | 6 | 83.0 |
| internal/resource | 176 | 3 | 14 | 5 | 88.0 |
| internal/seglog | 1036 | 13 | 35 | 10 | 79.0 |
| internal/sim | 1884 | 10 | 75 | 20 | 86.8 |
| internal/simnet | 161 | 1 | 22 | 5 | 100.0 |
| internal/tlsutil | 56 | 3 | 0 | 0 | 96.9 |
| internal/vfs | 489 | 6 | 38 | 8 | 70.1 |
| internal/wire | 864 | 71 | 2 | 12 | 97.2 |
| streams | 954 | 18 | 43 | 27 | 88.8 |
| tools/measure | 150 | 3 | 0 | 2 | n/a |

`test/e2e` runs real processes, so it has no statements of its own and the daemon
code run inside those processes is not counted in any figure above. `bench/sfbench`,
`internal/proctest` and `tools/measure` are tools and are not covered by tests.
Branch coverage: not measured (the Go toolchain does not report it). Merged coverage
across packages (`COVER_MERGED=1`) was not run for this record.

## Defects found by testing and fixed this round

- `acks=leader` produce was never answered when the entry applied before the
  acknowledgement pass (single replica). Found by driving `sfctl produce -acks leader`.
  Regression test `TestAcksLeaderSingleReplicaIsAnswered`.
- A freshly started broker answered final `unknown_topic` instead of retriable
  `unavailable` on produce, fetch and list-offsets. Found when the client began
  caching topic metadata. Regression test `TestFreshBrokerAnswersUnavailableNotUnknownTopic`.
- Read-after-create: a metadata follower that had not applied a just created topic
  answered `unknown_topic`, which the client treated as final. Found by the process kill
  tests in an acceptance run. The client now asks the controller first. Regression test
  `TestUnknownTopicIsConfirmedWithTheController` (verified to fail without the fix).
- The client fetched topic metadata on every batch (only full responses were cached).
- A 2 s wall-clock limit in the slow-client test failed under race and load; now 5 s
  (a blocked event loop would take 30 s).
- Streams: watermark advanced per batch instead of per record; checkpoints taken from
  consumer position instead of processed offsets. Both found by the streams tests.

## Not run

Long fuzz campaigns; simulation with more than the default seeds in this round;
whole-tree race run after the final change; a multi-host cluster; any test on a
platform other than Linux amd64; external security review; the Docker image build
(no Docker daemon was available) and the CI workflow (never executed on a CI service).
