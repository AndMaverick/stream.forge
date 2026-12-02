# Independent engineering review (Round IV)

Reviewer: not the builder of this product. Starting commit 49b2d8d. All findings
below were reproduced before any change; every fix has a regression test that
failed first on the starting code.

## Scope and method

Priority: distributed reliability and operational correctness. Read the Raft node
and storage, partition replication and apply path, metadata and group state
machine, the node server, the client producer and consumer, `sfctl`, the shell
tools, Dockerfile, compose, systemd unit and CI workflow. Attacks: lost
acknowledged writes, producer retries across timeouts, commit ordering, rebalance,
shutdown and resource release, readiness handling. Real processes were used for
the quick starts.

## Confirmed defects

| Id | Severity | Cause | Evidence |
|---|---|---|---|
| R1 | critical | After a delivery timeout an idempotent producer reused the sequence numbers of the batch whose fate was unknown. A broker that had stored it took the next batch of equal record count for a retry, answered success with `Duplicate` set and dropped it: an acknowledged write silently lost. | `TestIdempotentSequenceAfterDeliveryTimeout`: before, 0 copies stored, result `{Offset:1 Duplicate:true}` |
| R2 | high | `tools/localcluster.sh start` polled readiness 100 times and then printed "cluster ready" whether or not a check had succeeded; a dead broker, a broker on a port held by another process, or one of three never ready all ended in "ready" with exit 0. `up` did not check at all. | Five tests in `test/scripts`; before, all five failed (exit 0 and "cluster ready" with every readiness check failing) |
| R3 | high | `sfctl consume -n N -commit` committed the consumer position, which can be past the records printed (a poll returns more than `-n` lets through). Unprinted records were committed and skipped by the group. | `TestConsumeCommitCoversOnlyPrintedRecords`: 3 printed of 10, committed 10, lag 0 |
| R4 | medium | `Consumer.Commit` skipped partitions whose position was not above the last offset committed, so seek back, replay, commit stored nothing. | `TestCommitAfterSeekBackwardsStoresThePosition`: committed stayed 10, wanted 3 |
| R5 | medium | `docker-compose.yml` passed `-secret-file` in `command`; the documented `docker compose run --rm sfctl topics create ...` replaces the command, so the call ran unauthenticated. | `TestComposeKeepsSfctlCredentialsOutOfTheCommand` (file text only; Docker not run) |
| R6 | low | CI guard `! grep -q '^require' go.mod` cannot fail a step run with `-e` (a `!` pipeline is exempt). | Demonstrated with `bash -e`; guard rewritten as `if` |
| R7 | low | `tools/measure.sh` read only FAIL lines in test output; a `go test` that exited nonzero without one passed. Reproduced with an invalid flag. | `TestMeasureFailsWhenGoTestFailsWithoutAFailLine` |

## Corrected defects

All in the review commits after 49b2d8d (`git log 49b2d8d..`). R1: `client/producer.go`
(the producer id is replaced on delivery timeout, so every partition restarts at
sequence zero). R2, R7: `tools/localcluster.sh`, `tools/measure.sh`. R3:
`cmd/sfctl/main.go`. R4: `client/consumer.go`. R5: `docker-compose.yml`. R6:
`.github/workflows/ci.yml` (also `permissions: contents: read`). The systemd unit gained `StateDirectory=streamforge/%i` so the data directory exists under `ProtectSystem=strict` (inspected, not run).
`tools/localcluster.sh` additionally refuses a start over a running cluster or a
busy port, waits for stop and `kill`, and makes ports overridable (`PORT_BASE`)
so the tests do not collide with a real cluster.

## Challenged and held

- Raft: pre-vote, check-quorum lease, commit of current-term entries only, vote
  and term persisted and synced before any message leaves, conflict handling that
  refuses to overwrite committed entries. No violation found by reading.
- Replication and recovery: apply is deterministic and skips entries already in the
  segment log by Raft index; the segment log is rebuilt from the WAL after a crash;
  `applied.ckpt` marks a replica degraded when its data is behind its snapshot.
  Simulation with `SF_SIM_SEEDS=200` (all fault classes, 3 and 5 brokers, majority
  loss, corruption): no invariant violation, 448 s at load 3 to 4.
- Stale leaders: a partitioned leader cannot commit; its produce calls end in
  `ErrProposalLost` or timeout, pending state is failed on role change.
- Producer deduplication is decided at apply time on every replica, not at the leader.
- Consumer commits are fenced by group generation and assignment; a commit never
  moves past records that Poll returned except through R3.
- Resources: `TestStopAndCloseReleaseGoroutinesAndFileDescriptors` (3 brokers,
  idempotent producer, group consumer, stop all) returns to the starting goroutine
  and descriptor counts. Passes; no leak found.
- README single broker quick start run literally: works as written. The three
  broker quick start was run literally and by `TestReadmeThreeBrokerQuickStart`
  (SIGKILL of broker 1, 2000 records, group consume exactly once each, lag 0).

## Unexecuted checks

- Docker build, compose and CI runs: no daemon or runner; the Dockerfile, compose
  file, systemd unit and workflow were inspected (YAML parses) and not validated by
  execution.
- `staticcheck` and `govulncheck`: not installable, the egress policy denies
  `proxy.golang.org`. The module has no dependencies; the standard library's
  vulnerability status for Go 1.24.7 was not checked. `go vet` and `gofmt -s` are clean.
- Real power-loss, multi-host and long soak tests; branch coverage; long fuzzing.

## Accepted limitations (new or sharpened by this review)

- `Node.Stop` bounds only the leadership handover by its context; a hung
  connection or file operation is bounded by the supervisor (systemd
  `TimeoutStopSec=30`), not by `-shutdown-timeout`.
- Offset fetch is served from the controller's local state without a quorum round;
  for about one election timeout a deposed controller can return older committed
  offsets (duplicates, never skipped records).
- Producer sequence state is rebuilt from the retained segments on restart; if
  retention removes a producer's last batch on one replica only, replicas could
  disagree on a retry of that batch. Needs retention to outrun a retry window.
- A consumer that is expired and rejoins keeps its old position for partitions it is
  given again, so it may reprocess records (at least once holds) and its next commit
  can move the committed offset backwards. `OnRevoked` runs after the new generation
  is installed, so a commit there for a revoked partition is rejected.
- The WAL replay treats the first bad record as the end of the log (torn write
  assumption); mid-file corruption drops later records on that replica.
