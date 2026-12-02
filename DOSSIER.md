# stream.forge: technical dossier

Proprietary and confidential. Copyright (c) 2026 AndMaverick LLC. All rights reserved.

This dossier records what the repository contains and what was verified, with
the commands that reproduce each number. Nothing in it is a statement about
deployment, customers or production use: there are none. Measurements are
reproducible with `tools/measure.sh`, `go test`, and `bench/sfbench`.

## 1. Purpose and operational use cases

stream.forge is a distributed, replicated event streaming platform: durable,
ordered, partitioned logs that producers append to and consumers read, with
consumer groups, and a library for windowed stream processing on top. The use
cases the design targets are: a durable event bus between services, a work or
change-feed log with replay, and event-time aggregation of such streams. These
are design targets; no deployment of any kind has been made, so no operational
history exists.

## 2. Languages and architectural components

Go 1.24, standard library only; one module (`streamforge`); no cgo; no generated
code. Shell for `tools/*.sh`; YAML and Dockerfile for packaging. Components
(docs/ARCHITECTURE.md): broker daemon `streamforged`; admin CLI `sfctl`; Go client;
streams library; internal packages for the broker core, Raft, segmented log, record
format, wire protocol, node server, filesystem abstraction with crash model,
simulated network, cluster simulator, resource protection, codec, TLS helper and a
process harness.

## 3. Source measurements (`go run ./tools/measure`, go/ast based)

| | Files | Lines | Code lines (no blanks or comments) | Functions | Methods | Types |
|---|---|---|---|---|---|---|
| Application and tool source | 43 | 17003 | 14656 | 213 | 593 | 198 |
| Test source | 26 | 8872 | 8229 | 293 | 36 | 16 |

Test functions: 200; fuzz targets: 6; Go packages: 21 (after the Round IV review).
Application source includes `cmd/`, `client/`, `streams/`, `internal/`, `bench/sfbench` and
`tools/measure`. Per package figures below and the coverage column are from the
starting commit 49b2d8d and were not remeasured in Round IV (the review changed
about 20 lines of application code; totals above are current):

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

## 4. Test results and methodology

All packages pass (`tools/measure.sh`, recorded in `measurements/test-cover.txt`).
Methodology, layers, race and fuzz results, and what was not run are in docs/TESTING.md.

## 5. Coverage

Statement coverage per package is in the table above and in docs/TESTING.md. Branch
coverage was not measured.

## 6. Benchmarks and conditions

Measured with `bench/sfbench` against three broker processes on one 2 vCPU machine
shared with other jobs (load average 3 to 5), fsync before every acknowledgement. Full
tables, environment and the earlier smaller run are in docs/BENCHMARKS.md and
`bench/results/`. Headline figures from the 300,000 message run, single run each:

- Producer, replication factor 3, `acks=all`, 1 KiB messages: 30,136 messages/s with one
  producer, 36,205 with four; 100 byte messages with four producers: 236,506 messages/s.
- Consumer, 3 partitions: 347,045 messages/s (277 MB/s).
- Commit latency with one message in flight, rf 3: p50 1.94 ms, p99 3.21 ms.
- End to end latency, rf 3: p50 2.07 ms, p99 5.03 ms.
- Leader SIGKILL: first acknowledged write 631 ms after the kill.
- All three brokers SIGKILLed: ready 1,049 ms after restart, first fetch served at 1,993 ms.

No repeat runs or confidence intervals; no comparison with any other system was made.

## 7. Defects discovered and corrected

Round I and II (from the repository history and docs/TESTING.md): Raft configuration
change replay by a joining replica; batch CRC not covering the base offset; reassignment
orphaning a partition in flight; a degraded replica thrashing leadership; dormant segment
corruption (a scrubber was added); `OffsetForTime` missing batches after the last sparse
index entry; a restarted or lagging broker answering `unknown_topic` from stale metadata.
Round III: the six defects listed in docs/TESTING.md.
Round IV (independent review, docs/REVIEW.md): R1 critical, an idempotent producer reused
sequence numbers after a delivery timeout and could lose an acknowledged batch as a
duplicate; R2 and R3 high, `localcluster.sh` announced readiness after failed checks and
`sfctl consume -n -commit` committed unprinted records; R4 and R5 medium, commit after seek
backwards stored nothing and the compose `sfctl` service lost its credentials; R6 and R7 low,
a CI guard that could not fail and `measure.sh` ignoring the exit status of `go test`. All
seven fixed with regression tests.

## 8. Security verification performed

- Authentication: HMAC-SHA256 mutual challenge-response, tested for a wrong secret,
  garbage and timeouts during the handshake, and a server that cannot prove the secret
  (the client rejects it); the daemon refuses to start without an auth file unless
  `-insecure-anonymous` is given, and refuses anonymous mode for a multi broker cluster
  (tested). Replay and tampering of individual frames were not tested as such.
- Authorisation: per-user ACLs with prefix patterns, rule matching tested in `wire.TestAccessControl`, denial over real connections in `node.TestAuthenticationAndAccessControl` (not every API individually).
- TLS and mutual TLS: tested with generated certificates.
- Malformed input: truncation and trailing-byte rejection in all codecs, six fuzz
  targets (short runs, see docs/TESTING.md), malformed traffic and slow-client tests.
- Secrets are read from files or the environment, never from a command line flag.
- Not done: external review or penetration test, static analysis beyond `go vet`, a
  dependency audit (there are no dependencies), long fuzzing. See docs/SECURITY.md.

## 9. External dependencies and licences

None. The module has no `require` lines. Binaries include the Go standard library
(BSD-3-Clause). `sbom.cdx.json` is the CycloneDX record (regenerate with `tools/sbom.sh`).

## 10. Provenance and engineering history

The git history of this repository is unmodified and every commit is authored as
AndMaverick. Development took place in three rounds on 2026-12-01 (storage, Raft and
broker core and simulation; wire protocol, node server and client; daemon, CLI, streams,
client tests, process tests, benchmarks and documentation), followed by completion work
on 2026-12-02 that is part of the same history (`git log` lists every commit).
The software was developed for and is owned by AndMaverick LLC. There has been no
deployment, no customer or user, and no production use.

## 10a. Evolution index and compatibility check

docs/EVOLUTION.md indexes every documented defect with its fixing commit, files and
regression tests, the architectural changes visible in `git log`, the unresolved
problems kept on purpose, and the reproduction commands. `tools/compatcheck.sh`
opens a segment log written by the first commit of `internal/seglog` (ba60d5f) with
the current code: it is rejected, because the checksum coverage changed in cad5f90
with the format version unchanged (recorded in docs/EVOLUTION.md, section 5.2, and
docs/ON_DISK_FORMAT.md). No deployment ever held data in the earlier layout.

## 11. Known limitations and remaining work

The full list is docs/LIMITATIONS.md. In short: no exactly-once delivery (at least once,
with bounded idempotence); metadata group membership is the static broker list; no topic
deletion, no producer state expiry; one instance per stream job; repair of a corrupted
replica is an operator action; benchmarks are single runs on a small shared machine;
Docker image, compose stack and CI workflow were inspected in Round IV but never executed; no external security
review; branch coverage unmeasured.
