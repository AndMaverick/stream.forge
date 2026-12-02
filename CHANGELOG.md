# Changelog

There have been no releases. The product was built in three consecutive
development rounds (all on 2026-12-01 by the commits listed in DOSSIER.md); each
heading groups what a round changed. Versions are not assigned.

## Round IV: independent review (commits after 49b2d8d)

Fixed (details and evidence in docs/REVIEW.md)
- Idempotent producer reused sequence numbers after a delivery timeout, which could
  drop an acknowledged batch as a duplicate.
- `tools/localcluster.sh` announced readiness after failed or expired checks; it now
  fails, stops what it started and checks `up` as well.
- `sfctl consume -n -commit` committed records it had not printed.
- `Consumer.Commit` after a backwards `Seek` stored nothing.
- Compose `sfctl` service lost its credentials when run with a command.
- CI dependency guard could not fail; `tools/measure.sh` ignored the exit status of
  `go test`; systemd unit now creates its state directory.

Added: regression tests (`test/scripts`, client, sfctl), a goroutine and descriptor
leak test, `docs/REVIEW.md`.

## Round III: completion (commits 9033b33 to the HEAD of this round)

Added
- `cmd/streamforged` daemon and `cmd/sfctl` administration CLI, `internal/tlsutil`.
- `streams` library: stages, tumbling, sliding and session windows, aggregators,
  watermark tracker, late events and dead letter topic, checkpointed runner with
  backpressure and replay.
- Dedicated client tests with a fault injecting proxy; end-to-end tests with real
  processes, SIGKILL and restart (`test/e2e`, `internal/proctest`).
- Benchmark harness `bench/sfbench`, measurement tools `tools/measure.sh`,
  `tools/measure`, `tools/sbom.sh`; recorded results in `bench/results/`.
- Documentation set, ADRs 0001 to 0010, Dockerfile, docker-compose.yml, systemd unit,
  CI workflow, CycloneDX SBOM, NOTICE.

Fixed
- `acks=leader` produce was never answered when the entry committed and applied
  before the leader acknowledgement pass ran (a single replica): the producer waited
  until its delivery timeout. Found by driving `sfctl produce -acks leader`.
- A broker that had just started answered `unknown_topic` (final) instead of
  `unavailable` (retriable) to produce, fetch and list-offsets for topics it had
  not learned yet; only metadata requests were guarded. Found when the client began
  caching topic metadata and `TestRestartRecoversData` failed.
- Read-after-create: a topic acknowledged by the controller could be answered
  `unknown_topic` by a metadata follower that had not applied it yet, and the client
  treated that as final. The client now asks the controller before accepting
  `unknown_topic`. Found by the process-kill end-to-end tests (two failures in one
  acceptance run); regression test `TestUnknownTopicIsConfirmedWithTheController`.
- The client asked the broker for topic metadata on every produce batch and every
  fetch, because only full metadata responses were cached. Topic metadata is now
  cached for 30 seconds and dropped on any failed request.
- `TestSlowClientIsDisconnectedAndBrokerStaysResponsive` failed under the race
  detector at load 7 with a 2 s responsiveness limit; the limit is 5 s (a blocked
  loop would take 30 s).

## Round II: wire protocol, server, client

`internal/wire` (frames, handshake, ACLs, codecs, fuzz target), `internal/node`
(TCP server, peer transport, TLS, HTTP endpoints), `client` (admin, producer,
consumer). Fixed: a restarted or lagging broker answering `unknown_topic` from stale
metadata (metadata path only).

## Round I: storage, consensus, broker core, simulation

`internal/vfs`, `record`, `seglog`, `raft`, `simnet`, `resource`, `codec`,
`cluster`, `sim`. Fixed: Raft conf-change replay by a joining replica; batch CRC
not covering the base offset; reassignment orphaning a partition mid flight;
degraded replica thrashing leadership; dormant segment corruption (now scrubbed);
`OffsetForTime` missing batches after the last sparse index entry.
