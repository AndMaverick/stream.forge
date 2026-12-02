# stream.forge

A distributed, replicated event streaming platform written in Go with no
dependencies beyond the standard library: topics split into partitions, each
replicated by its own Raft group; producers, consumers and consumer groups;
authentication, ACLs and optional TLS; a stream processing library with event
time windows, watermarks and checkpointed state.

Proprietary and confidential, Copyright (c) 2026 AndMaverick LLC. See LICENSE.
This is newly developed software. It has been tested as described in
docs/TESTING.md and measured as described in docs/BENCHMARKS.md. It has no
production history and nothing here claims any.

## What it does

- Append-only partitioned logs, replicated with Raft; `acks=all` means a majority
  has the record on disk (fsynced) and has applied it.
- A Go client with a batching producer (compression, idempotent retries, bounded
  buffer) and a consumer (standalone or group with range, round-robin or sticky
  assignment, committed offsets, rebalance callbacks).
- A broker daemon (`streamforged`) and an admin CLI (`sfctl`).
- Retention by age and size, log compaction, overload protection, health and
  Prometheus style metrics.
- A stream processing library (`streams`): filter, map, tumbling, sliding and session
  windows, aggregation, watermarks, late events with a dead letter topic,
  checkpoint and restore, replay, backpressure.

What it does not do is listed in docs/LIMITATIONS.md. In particular: there is no
exactly-once claim, a cluster cannot gain or lose brokers while running, and
topics cannot be deleted.

## Quick start

Needs Go 1.24 or newer.

```
go build -o streamforged ./cmd/streamforged
go build -o sfctl ./cmd/sfctl

# one broker, no authentication, for a first look (never expose this)
./streamforged -id 1 -data ./data -listen 127.0.0.1:9092 -http 127.0.0.1:9093 -insecure-anonymous &

export SF_BROKERS=127.0.0.1:9092
./sfctl topics create orders -partitions 2
printf 'hello\nworld\n' | ./sfctl produce -topic orders
./sfctl consume -topic orders -n 2 -wait 3s
./sfctl status
curl -s 127.0.0.1:9093/readyz
kill -TERM %1        # graceful stop
```

Three brokers with authentication on one machine, then kill the leader of a
partition and watch the producer carry on:
(`start` and `up` exit nonzero and say which broker failed unless every broker
answers `/readyz`; the walk through below is run by `go test ./test/scripts`):

```
tools/localcluster.sh start
export SF_BROKERS=127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094 SF_USER=admin SF_SECRET=local-admin-secret
sfctl="/tmp/streamforge-local/bin/sfctl"
$sfctl topics create orders -partitions 3 -rf 3
seq 1 1000 | $sfctl produce -topic orders -idempotent
$sfctl metadata orders                    # note a leader id
tools/localcluster.sh kill 1              # SIGKILL broker 1
seq 1001 2000 | $sfctl produce -topic orders -idempotent
tools/localcluster.sh up 1                # it recovers from its own disk
$sfctl consume -topic orders -group g1 -n 2000 -wait 5s -commit | wc -l
$sfctl lag -group g1 -topic orders
tools/localcluster.sh clean
```

The same path as an automated test, with real processes, a producer, SIGKILL of the
leader mid-write, restart, a consumer group and a check of every acknowledged
record: `go test -p 1 ./test/e2e` (`TestProducerToClusterToConsumer`,
`TestSIGKILLLeaderMidWrite`).

## Use as a library

```go
c, _ := client.New(client.Config{Brokers: []string{"127.0.0.1:9092"}})
defer c.Close()
p := c.NewProducer(client.ProducerConfig{Idempotent: true})
res, err := p.SendSync(ctx, client.Message{Topic: "orders", Key: []byte("u1"), Value: []byte("hello")})
...
k, _ := c.NewConsumer(ctx, client.ConsumerConfig{Group: "billing", Topics: []string{"orders"}})
recs, _ := k.Poll(ctx)
// process, then commit: at least once
k.Commit(ctx)
```

The module is `streamforge`; packages outside `internal/` are `client` and `streams`.
A windowed job example is in docs/API.md and `streams/runner_test.go`.

## Documentation

| Document | Contents |
|---|---|
| docs/ARCHITECTURE.md | components, replication, storage, groups, diagrams |
| docs/PROTOCOL.md, docs/ON_DISK_FORMAT.md | wire and disk layouts, error codes |
| docs/API.md | daemon flags and endpoints, `sfctl`, client and streams APIs |
| docs/DEPLOYMENT.md, docs/OPERATIONS.md, docs/TROUBLESHOOTING.md | running it |
| docs/SECURITY.md | security model, verification done, known weaknesses |
| docs/TESTING.md, docs/BENCHMARKS.md | what was tested and measured, with numbers and conditions |
| docs/LIMITATIONS.md | what it does not do |
| docs/DEVELOPMENT.md, docs/adr/ | working on it; design decisions |
| docs/EVOLUTION.md | defect and correction index with commits and tests, architectural changes, unresolved problems, reproduction commands |
| DOSSIER.md, STATUS.md, CHANGELOG.md, NOTICE.md | technical dossier, state of the tree, history, notices |
