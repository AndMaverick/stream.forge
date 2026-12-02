# Evolution, defects and open problems

This document indexes how the code changed in its recorded history, which defects
were found and corrected, where the hard parts are, and what is deliberately left
open. Every commit hash below was checked with `git show --stat` or `git show` in
this repository (20 commits, 2026-12-01 to 2026-12-02, all authored as AndMaverick).
Test names were checked against the files in the named commits. Nothing here is a
claim about deployment: there has been none.

Sources: docs/REVIEW.md, CHANGELOG.md, DOSSIER.md, docs/TESTING.md, `git log`.

## 1. Defect and correction index

### 1.1 The twelve hardest, with why

| Id | Symptom | Root cause | Fix commit | Source files | Regression tests | Why this is hard |
|---|---|---|---|---|---|---|
| R1 | An acknowledged write was silently lost after a delivery timeout (0 copies stored, answer `{Offset:1 Duplicate:true}`). | After a timeout an idempotent producer reused the sequence numbers of a batch whose fate was unknown. A broker that had stored it took the next batch of equal record count for a retry and dropped it as a duplicate. Fix: replace the producer id (`resetPID`) so every partition restarts at sequence zero. | 5d7ccd5 | `client/producer.go` (`worker.deliver`) | `TestIdempotentSequenceAfterDeliveryTimeout` (client) | Protocol semantics under unknown outcome. Correctness depends on what the broker may have done, which the client cannot observe. Deduplication is decided at apply time on every replica, so the error is invisible to the leader. |
| D1 | A replica that joined late derived the wrong Raft membership when replaying its log. | Configuration changes were deltas; the founders' bootstrap configuration lived only in the snapshot record at index 0 of the founders' logs. Fix: the leader stamps every conf-change entry with the full resulting configuration (`ConfChange.Full`, `Membership.Next`). | 62f668d | `internal/raft/types.go`, `internal/raft/node.go` | `TestJoinerReplayingLogDerivesTrueMembership`, `TestConfChangeRoundTrip` (raft) | Consensus replay determinism. A log must mean the same thing to a node that did not witness its history. Changes the entry encoding. |
| D2 | A flipped bit in a batch's base offset passed validation and reached consumers. | The batch CRC covered bytes 16 to end only, because the log assigns the base offset after encoding. Fix: `batchSum` covers every byte except the CRC field; `Assign` recomputes the checksum when the log stamps the real offset. | cad5f90 | `internal/record/record.go` | `TestEveryBitFlipDetected` (record; the old exemption for bytes 0 to 7 was removed) | Integrity. The field that is rewritten after encoding must still be protected. This changed the on-disk checksum without changing the magic byte (section 4, C1). |
| D3 | Reassigning a partition while a previous reassignment was part-way could orphan it. | The metadata state machine replaced or cancelled `Target` while the group's Raft membership was between `Replicas` and `Target`. Members in neither set had their replicas deleted while the group still counted them. Fix: one reassignment per partition at a time; a different request returns `ErrInProgress`. | cad5f90 (fix); tests added in f1cc7a9 | `internal/cluster/meta.go` | `TestReassignRules` (meta_test.go), `TestReassignMovesPartitionAndRefusesOverlap` (broker_test.go) | Membership change interleaved with a replicated state machine. The directed tests were added in the commit after the fix. |
| D4 | A replica whose data log was damaged could win leadership and thrash elections. | The Raft node had no way to refuse leadership while still voting and replicating. Fix: `Node.SetCanLead`; a degraded replica ignores transfers and does not campaign; leadership transfer now rotates through candidates (`p.xfer`). | cad5f90 | `internal/raft/node.go`, `internal/cluster/partition.go` | `TestCorruptionOnly`, `TestAllFaultsWithCorruption` (sim scenarios; no directed test) | Liveness against a node that is safe to count in a quorum but unsafe to lead. |
| D5 | Dormant corruption in a closed segment was only found when something read it. | No background verification. Fix: periodic `Log.Scrub` from the partition pump (`ScrubMs`); a finding fail-stops the replica, which reopens, truncates at the damage and marks itself degraded if committed data was lost. | cad5f90 | `internal/cluster/partition.go`, `internal/seglog/seglog.go` | `TestCorruptionOnly`, `TestAllFaultsWithCorruption` (sim); `TestCorruptSegmentIsDetectedNeverServed` (cluster, f1cc7a9) | Crash recovery plus integrity: the repair path must not serve damaged data and must not lose committed data silently. |
| D6 | `acks=leader` produce was never answered on a single replica; the producer waited until its delivery timeout. | The acknowledgement callback ran in `resolveLeaderAcks`; if the entry committed and applied first (one replica commits at once), `apply` did not answer it. Fix: `apply` answers an `AcksLeader` callback that is still pending. | 9033b33 | `internal/cluster/partition.go` | `TestAcksLeaderSingleReplicaIsAnswered` | Ordering race between two completion paths. Found by driving the CLI, not by the earlier tests. |
| D7 | Read-after-create: a just created topic could be answered `unknown_topic` (final) by a metadata follower that had not applied it. | The client treated `unknown_topic` from any broker as final. Fix: the client asks the controller before accepting it. | 930fcb2 | `client/client.go` | `TestUnknownTopicIsConfirmedWithTheController` (client; recorded in docs/TESTING.md as verified to fail without the fix) | Consistency across a leader and lagging followers. Surfaced as two failures in one acceptance run of the process-kill tests. |
| D8 | A restarted or lagging broker answered final `unknown_topic` from stale metadata. | First fix covered only metadata requests (af38147, `metaCurrent`). Produce, fetch and list-offsets still answered final. Fix: one function, `unknownTopicCode`, used on every path. | af38147, then 0952bf1 | `internal/cluster/broker.go` | `TestFreshBrokerAnswersUnavailableNotUnknownTopic` (and `TestRestartRecoversData`, which exposed it) | A correct rule applied on one path of several. The two commits are a real example of a partial fix completed later. |
| R3 | `sfctl consume -n N -commit` committed records it never printed; the group skipped them (3 printed of 10, committed 10, lag 0). | It committed the consumer position, which can be past the printed records because a poll returns more than `-n` lets through. Fix: commit the offsets of printed records (`CommitOffsets`). | 5d7ccd5 | `cmd/sfctl/main.go` | `TestConsumeCommitCoversOnlyPrintedRecords` (sfctl) | Commit ordering: delivery to the user and offset commit are different events. |
| R4 | Seek back, replay, commit stored nothing (committed stayed 10, wanted 3). | `Consumer.Commit` skipped partitions whose position was not above the last committed offset. | 767d1fa | `client/consumer.go` | `TestCommitAfterSeekBackwardsStoresThePosition` (client) | Offset state machine with fencing by generation and assignment. The skip was an optimisation that was wrong after a seek. |
| R2 | `tools/localcluster.sh start` printed "cluster ready" with exit 0 after every readiness check failed. | It polled readiness 100 times and printed ready whether or not any check succeeded; `up` did not check. Fix: fail, stop what was started, name the broker; refuse busy ports and a running cluster. | 5d7ccd5 | `tools/localcluster.sh` | `TestStartFailsWhenNoBrokerBecomesReady`, `TestStartFailsWhenOnlySomeBrokersBecomeReady`, `TestStartFailsFastWhenABrokerExits`, `TestStartRefusesAPortInUse`, `TestUpFailsWhenBrokerDoesNotBecomeReady` (`test/scripts`; five failed before the fix per REVIEW) | Process supervision with real sockets. Related test `TestReadmeThreeBrokerQuickStart` runs the documented three broker walk through. |

### 1.2 The rest

| Id | Symptom | Root cause | Fix commit | Source | Regression test |
|---|---|---|---|---|---|
| D9 | `OffsetForTime` missed batches after the last sparse index entry. | The search skipped a segment when no index entry had `ts >= target`, but batches after the final entry are not indexed. | f1cc7a9 | `internal/seglog/seglog.go` (`OffsetForTime`) | `TestOffsetForTimeFindsBatchesAfterLastIndexEntry` |
| D10 | Client asked the broker for topic metadata on every produce batch and fetch. | Only full metadata responses were cached (`meta`, `metaAt`). Fix: per topic cache (`tcache`, 30 s TTL, dropped on any failed request). | cd2a253 | `client/client.go` | Exercised by the client suite (`client/client_test.go`, `client/internal_test.go`); no dedicated test |
| D11 | `TestSlowClientIsDisconnectedAndBrokerStaysResponsive` failed under the race detector at load 7. | A 2 s responsiveness limit; a blocked loop would take 30 s. Limit set to 5 s. | 0952bf1 | `internal/node/node_test.go` | the test itself |
| R5 | `docker compose run --rm sfctl topics create ...` ran unauthenticated. | `-secret-file` was in `command`, which `run` replaces. | a3b76f4 | `docker-compose.yml` | `TestComposeKeepsSfctlCredentialsOutOfTheCommand` (file text only; Docker not run) |
| R6 | CI dependency guard could not fail. | `! grep -q '^require' go.mod` is exempt from `bash -e`. Guard rewritten as `if`; workflow permissions `contents: read`. | a3b76f4 | `.github/workflows/ci.yml` | none; demonstrated with `bash -e` (docs/REVIEW.md) |
| R7 | `tools/measure.sh` passed when `go test` failed without a FAIL line. | It read only FAIL lines. Reproduced with an invalid flag. | a3b76f4 | `tools/measure.sh` | `TestMeasureFailsWhenGoTestFailsWithoutAFailLine` |
| L1 | Resource leak check, not a defect: no goroutine or descriptor leak found. | n/a | 767d1fa (test added) | `internal/node/leak_test.go` | `TestStopAndCloseReleaseGoroutinesAndFileDescriptors` |

Documented but not isolated to a fix commit (so not indexed above): the two streams
defects in docs/TESTING.md (watermark advanced per batch instead of per record;
checkpoints taken from consumer position instead of processed offsets). The streams
library arrives in one commit (bf3a0db) and both were found while it was written.

## 2. Architectural evolution (real changes, from `git log`)

| Area | Earlier | Later | Commits | Why |
|---|---|---|---|---|
| Batch checksum | CRC-32C over bytes 16 to end; base offset excluded because the log assigns it after encoding | CRC over every byte except the CRC field; `Assign` recomputes it | ba60d5f to cad5f90 | A flipped base offset was served to readers (D2). Same magic byte, so not self describing (C1). |
| Raft configuration changes | Delta entries (`Apply`) | Entries carry the full resulting configuration (`Full`, `Members`, `Next`) | 19ec330 to 62f668d | A joiner replaying the log could not know the bootstrap configuration (D1). |
| Leadership of a damaged replica | Any voter could lead; transfer targeted one member | `SetCanLead`; transfer rotates through candidates | 19ec330 to cad5f90 | Degraded replicas thrashed leadership (D4). |
| Partition reassignment | A new request replaced the target | One reassignment at a time, `ErrInProgress` otherwise | 655aeb2 to cad5f90 | Orphaned partitions (D3). |
| Corruption detection | At open and at read | Plus periodic scrub that fail-stops the replica | ba60d5f to cad5f90 | Dormant corruption (D5). |
| Metadata staleness | Only metadata responses answered `unavailable` while stale | One `unknownTopicCode` for every request path | af38147 to 0952bf1 | A client with a cached leader reached a stale broker directly (D8). |
| Client unknown topic | `unknown_topic` was final | Confirmed with the controller first | 0952bf1 to 930fcb2 | Read-after-create (D7). |
| Client metadata cache | One whole metadata response, 30 s | Per topic entries, dropped on failure | af38147 to cd2a253 | Per batch metadata requests (D10). |
| Idempotent producer after timeout | Kept producer id and sequences | New producer id | 49b2d8d to 5d7ccd5 | Lost acknowledged write (R1). |
| `sfctl consume -commit` | Commit consumer position | Commit offsets of printed records | 49b2d8d to 5d7ccd5 | R3. |
| Script tests | `test/localcluster` | `test/scripts` (also covers `measure.sh` and compose) | 5d7ccd5 to a3b76f4 | Scope grew beyond the cluster script. |

## 3. Distinctive material

Subsystems and their interactions that carry the most reasoning, with the test that
exercises each. All use the standard library only.

- Raft with a crash model and a deterministic network: `internal/raft/node.go`
  (`campaign` with pre-vote, `quorumActive` check-quorum lease, `maybeCommit`
  committing current-term entries only, `handleAppend` conflict handling,
  `applyConfEntry`, `TransferLeadership`), WAL framing and torn tail cut in
  `internal/raft/storage.go` (`replay`, `rewrite`). Tests: `TestRandomFaultsKeepSafety`,
  `TestPreVotePreventsTermInflation`, `TestCheckQuorumStepsDownIsolatedLeader`,
  `TestMembershipChangesUnderFaults`, `TestLaggingFollowerCatchesUpBySnapshot`.
- A filesystem with a crash model: `internal/vfs/memfs.go` (`Mem.Crash` keeps
  synced data plus a seeded random, optionally garbled, prefix of unsynced data;
  `Mem.Corrupt`, `SetLimit` for disk full). Used by
  `TestCrashRecoveryPrefixProperty`, `TestCompactionCrashLeavesConsistentLog`,
  `TestDiskFullRollsBackPartialWrite`, `TestModelBasedRandomOps` (`internal/seglog`).
- Segmented log with advisory index and recovery: `internal/seglog/seglog.go`
  (`Open`, `loadSegment`, `tryFastLoad`, `Scrub`, `OffsetForTime`), compaction in
  `internal/seglog/compact.go`.
- Replicated partition apply: `internal/cluster/partition.go` (`apply` skips entries
  already in the segment log by Raft index, deduplicates producers at apply time,
  `driveReassign`, `failStop`, `SnapshotChunk`/`InstallChunk`). Tests:
  `TestRestartRecoversEverything`, `TestLaggingReplicaCatchesUpBySnapshotTransfer`,
  `TestIdempotentProducerDedupeAndSequenceCheck`, `TestDiskFullFailsStopThenRecovers`.
- Deterministic cluster simulation with invariant checkers: `internal/sim`
  (`Scenario.Run`, `Nemesis` fault classes, `Checker.CheckFinal`, per replica log
  scan). A run is a pure function of its seed: `TestDeterminismSameSeedSameTrace`.
  Fault scenarios: `TestAllFaultsCombined`, `TestAllFaultsFiveBrokersMajorityLoss`,
  `TestCorruptionOnly`.
- Consumer group coordinator in the metadata state machine with generation fencing
  and range, round robin and sticky assignors: `internal/cluster/meta.go`,
  `internal/cluster/assign.go` (`AssignSticky`), `TestGroupLifecycleAndFencing`.
- Event time stream processing: `streams/window.go` (tumbling, sliding, session
  merge), `streams/watermark.go` (per partition watermark with idle handling),
  `streams/runner.go` (`checkpoint`, `restore`, backpressure). Tests:
  `TestWindowerMatchesOracleOnDisorderedStream`, `TestSnapshotRestoreEquivalence`,
  `TestRunnerResumesFromCheckpointAfterCrash`, `TestRunnerReplayRecomputesFromEarliest`.
- Real process fault tests: `internal/proctest`, `test/e2e`
  (`TestSIGKILLLeaderMidWrite`, `TestSIGKILLWholeCluster`, `TestRollingSIGKILL`)
  verify every acknowledged record after kill and restart.

## 4. Unresolved engineering challenges kept on purpose

Taken from docs/LIMITATIONS.md, docs/REVIEW.md (accepted limitations) and this run.

| Id | Item | Reference |
|---|---|---|
| C1 | **On-disk compatibility.** The checksum change in cad5f90 kept `magic = 1`. A segment log written by the code before that commit is rejected by the current code: every batch fails its checksum. With the default recovery the whole log is cut and the data files are emptied. Run `tools/compatcheck.sh` (results in section 5). The format has no released version and no deployment, so nothing was migrated. A fix would bump the magic and accept both checksum layouts on read. | `internal/record/record.go` (`batchSum`, `Magic`), docs/ON_DISK_FORMAT.md |
| C2 | Static broker list; no add or remove of brokers; no topic deletion; no change of partition count after creation. | docs/LIMITATIONS.md, ADR 0010 |
| C3 | No exactly-once. Idempotence is bounded by broker producer state (last batch per producer per partition, never expired) and producer process life. | docs/LIMITATIONS.md, ADR 0007 |
| C4 | Producer state is rebuilt from retained segments; if retention removes a producer's last batch on one replica only, replicas could disagree on a retry. | docs/REVIEW.md |
| C5 | WAL replay treats the first bad record as the end of the log; mid file corruption drops later records on that replica. | docs/REVIEW.md |
| C6 | Offset fetch is served from the controller's local state without a quorum round; a deposed controller can return older offsets for about one election timeout. | docs/REVIEW.md |
| C7 | An expired consumer that rejoins keeps its old position for partitions it is given again; its next commit can move the committed offset backwards. | docs/REVIEW.md |
| C8 | `Node.Stop` bounds only the leadership handover; hung connections or files are bounded by the supervisor. | docs/REVIEW.md |
| C9 | Stream jobs: single instance, window state in memory and one checkpoint record (size limited by message limits), `Windower.Advance` scans all open windows. | docs/LIMITATIONS.md |
| C10 | Repair of a corrupted replica is an operator action. | docs/LIMITATIONS.md, ADR 0005 |
| C11 | Lowest statement coverage: `internal/vfs` 70.1 and `internal/seglog` 79.0 (Round III figures, DOSSIER.md section 3). Branch coverage not measured. | DOSSIER.md |
| C12 | Never executed: Docker build, compose stack, CI workflow. `staticcheck` and `govulncheck` could not be installed (egress policy). No power-loss, multi-host or long soak tests, no external security review. | docs/REVIEW.md, docs/TESTING.md |
| C13 | STATUS.md "Measured" figures are from Round III; DOSSIER.md section 3 has the current totals. Per package figures were not remeasured after the review. | STATUS.md, DOSSIER.md |
| C14 | Benchmarks are single runs on 2 shared vCPUs, no repeats or intervals. | docs/BENCHMARKS.md |

## 5. Reproducibility

Go 1.24 (`go version go1.24.7 linux/amd64`), standard library only, no network
needed to build.

```
go build ./... && go vet ./...
gofmt -l .
go test -p 1 -count=1 ./...                         # full suite, several minutes, real processes
go test -race -p 1 -count=1 ./client ./streams ./test/e2e
SF_SIM_SEEDS=200 go test -p 1 ./internal/sim
tools/measure.sh                                    # source figures, tests, coverage into measurements/
go run ./bench/sfbench -messages 300000 -out bench/results/my-run.json
go test ./internal/wire -run '^$' -fuzz FuzzDecoders -fuzztime 15s
tools/compatcheck.sh [earlier-commit]               # section 5.2
```

### 5.1 Results from this run (2026-12-02, 2 shared CPUs, `-p 1`)

- `go build ./... && go vet ./...`: clean (14 s). `gofmt -l .`: no output.
- `go test -p 1 -count=1 ./internal/record ./internal/seglog`: ok (0.014 s, 5.96 s).
- `./client -run 'TestIdempotentSequenceAfterDeliveryTimeout|TestCommitAfterSeekBackwardsStoresThePosition|TestUnknownTopicIsConfirmedWithTheController'`: ok (3.4 s).
- `./cmd/sfctl -run TestConsumeCommitCoversOnlyPrintedRecords`: ok.
- `./internal/cluster -run 'TestReassignRules|TestReassignMovesPartitionAndRefusesOverlap|TestAcksLeaderSingleReplicaIsAnswered|TestFreshBrokerAnswersUnavailableNotUnknownTopic'`: ok.
- `./internal/raft -run 'TestJoinerReplayingLogDerivesTrueMembership|TestConfChangeRoundTrip'`: ok.
- `./test/scripts -run TestReadmeThreeBrokerQuickStart`: ok (4.5 s), which runs the README three broker quick start.
- Not rerun in this run, results as recorded in the older documents: whole tree race run (6m34s, passes, at 767d1fa, STATUS.md); `SF_SIM_SEEDS=200` simulation (448 s, no violation, docs/REVIEW.md); fuzz 15 s per target (STATUS.md); benchmarks (docs/BENCHMARKS.md); coverage (DOSSIER.md section 3).

### 5.2 Backward compatibility check against a genuine earlier commit

`tools/compatcheck.sh` checks out ba60d5f (the first commit of `internal/seglog`,
unchanged in `internal/record`, `internal/seglog` and `internal/vfs` through 62f668d,
verified with `git diff --stat ba60d5f 62f668d`) in a temporary worktree, writes a
log with that code (40 batches of 5 records, 4 KiB segments, 3 segments, 200
records), then opens copies with the earlier code and with the current code.
Recorded output:

```
== earlier code reopens its own log (control)
  open: err=<nil>
  end offset 200, records readable 200
== current code, FailOnCorrupt
  open: err=seglog: corrupt data: segment 0 at position 0: record: corrupt batch: checksum mismatch
== current code, default recovery (truncates at the first damaged batch)
  report: {Segments:1 TruncatedBytes:4070 DroppedSegs:2 CorruptAt:segment 0 at position 0: ...checksum mismatch ...}
  end offset 0, records readable 0   (all three segments reduced to one empty segment)
```

Result: the current code does not read logs written before cad5f90. This is the
expected consequence of the checksum coverage change in section 2 with the format
version left unchanged (C1). It is recorded as a failure and no compatibility test
was added because none passes. The Raft WAL format (`internal/raft/storage.go`) has not
changed since its first commit, 19ec330. Whether a broker holding old segments would
recover them from its WAL or its leader was not run against old data here.
