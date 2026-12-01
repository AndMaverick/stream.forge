# API reference

Four interfaces: the daemon's flags and HTTP endpoints, the `sfctl` command line,
the Go client library (`streamforge/client`) and the stream processing library
(`streamforge/streams`). The wire protocol is in PROTOCOL.md. Go identifiers below
are exact; `go doc streamforge/client` and `go doc streamforge/streams` print the
full documentation comments.

## streamforged

```
streamforged -id N -data DIR (-auth-file FILE | -insecure-anonymous) [flags]
```

Every flag can also be set by an environment variable named `SF_` plus the flag
name in upper case with dashes as underscores (`-data` is `SF_DATA`); an explicit
flag wins.

| Flag | Default | Meaning |
|---|---|---|
| `-id` | required | broker id, a positive integer, unique in the cluster |
| `-data` | required | data directory |
| `-listen` | `0.0.0.0:9092` | address for clients and brokers |
| `-advertise` | the `-peers` entry for this id | address that clients and brokers are told to use |
| `-peers` | empty | all brokers including this one: `1=host:9092,2=host:9092,3=host:9092`; empty means a single broker |
| `-http` | empty (off) | address for `/healthz`, `/readyz`, `/metrics` |
| `-auth-file` | | JSON file with the cluster key, users and rules (see below) |
| `-insecure-anonymous` | false | no authentication; refused for more than one broker |
| `-tls-cert`, `-tls-key` | | PEM files; enable TLS on the listener and for broker to broker connections |
| `-tls-client-ca` | | require client certificates signed by this CA |
| `-tls-ca` | system roots | CA file trusted when dialing other brokers |
| `-tls-server-name` | host of the peer address | name checked when dialing other brokers |
| `-log-level`, `-log-format` | `info`, `json` | `debug` `info` `warn` `error`; `json` or `text`; logs go to stderr |
| `-tick` | 50ms | event loop tick; election timeout is 10 ticks, heartbeat 1 tick |
| `-idle-timeout` | 0 (off) | close client connections idle this long |
| `-max-pending-bytes` | 256 MiB | limit on accepted but unresolved produce bytes |
| `-produce-bytes-per-sec` | 0 (off) | per client id produce rate limit |
| `-scrub-interval` | 10m | interval between integrity scans of partition logs; a negative value disables |
| `-shutdown-timeout` | 15s | time allowed for a graceful stop |
| `-version` | | print the version |

The daemon exits with status 2 for a usage or configuration error and 1 if the
broker cannot start. It stops gracefully on SIGTERM or SIGINT: it hands over
partition leadership, closes connections and syncs its state.

### Auth file

```json
{
  "cluster_key": "at least 16 characters, shared by all brokers",
  "users": [
    {"name": "admin", "secret": "at least 8 characters", "admin": true},
    {"name": "app", "secret": "...", "rules": [
      {"allow": ["produce", "consume", "group"], "resources": ["orders.*", "audit"]}
    ]}
  ]
}
```

Operations: `produce`, `consume`, `group`, `admin`. Resources are topic names (for
`group`, group names); a pattern is an exact name, a prefix ending in `*`, or `*`.
`admin: true` allows every operation on every resource.

### HTTP endpoints (when `-http` is set)

| Path | Meaning |
|---|---|
| `/healthz` | 200 `ok` if the event loop answers within one second, else 503 |
| `/readyz` | 200 `ready` if a controller is known and no local replica is degraded or offline, else 503 with the reason |
| `/metrics` | Prometheus text format: connections, accepted, auth failures, forbidden requests, slow clients closed, bytes in and out, requests by API, peer message counts, event loop longest batch, pending produce bytes (and peak), topics, groups, `is_controller`, metadata term, broker counters, and per partition log start and end offsets, bytes, `is_leader`, `degraded`, `offline` and apply lag |

The HTTP endpoints are unauthenticated and unencrypted: bind them to a private
interface (SECURITY.md).

## sfctl

```
sfctl [-brokers a:9092,b:9092] [-user U] [-secret-file F] [-tls-ca F] [-tls-server-name N]
      [-tls-cert F -tls-key F] [-timeout 15s] COMMAND [flags]
```

Environment: `SF_BROKERS`, `SF_USER`, `SF_SECRET` (the secret itself; there is no
secret flag on purpose), `SF_TLS_CA`, `SF_TLS_SERVER_NAME`, `SF_TLS_CERT`, `SF_TLS_KEY`.

| Command | Meaning |
|---|---|
| `version` | print the version |
| `ping [addr]` | round trip to one broker |
| `status [addr]` | local state of one broker: controller, per partition role, term, commit, applied, log start and end, bytes, segments, flags, counters (admin) |
| `metadata [topic...]` | brokers, topics, leaders, replicas, pending moves |
| `topics create NAME [-partitions N] [-rf N] [-retention-ms N] [-retention-bytes N] [-compact]` | create a topic |
| `topics list` / `topics describe NAME` | |
| `offsets -topic T [-partition P] [-at earliest\|latest\|MS]` | offsets; without `-at` prints earliest and latest |
| `produce -topic T [-key K] [-partition P] [-acks all\|leader\|none] [-idempotent] [-sep S] [-base64]` | one record per stdin line; `-sep` splits `key SEP value` |
| `consume -topic T [-partition P] [-group G] [-from earliest\|latest\|OFFSET] [-n N] [-wait D] [-format text\|json] [-commit]` | read records; with `-group` join the group and use its committed offsets |
| `lag -group G -topic T` | committed offset, end offset and lag per partition |
| `reassign -topic T -partition P -to 1,2,3` | move a partition to a new replica set (admin) |

Exit status: 0 success, 1 the operation failed, 2 usage error.

## Go client (`streamforge/client`)

```go
c, err := client.New(client.Config{Brokers: []string{"b1:9092", "b2:9092"}, User: "app", Secret: "...", TLS: tlsCfg})
defer c.Close()

c.CreateTopic(ctx, "orders", client.TopicConfig{Partitions: 6, ReplicationFactor: 3})

p := c.NewProducer(client.ProducerConfig{Idempotent: true, Block: true})
err = p.Send(ctx, client.Message{Topic: "orders", Key: k, Value: v}, func(r client.Result, err error) { ... })
res, err := p.SendSync(ctx, client.Message{...})
p.Flush(ctx); p.Close(ctx)

k, err := c.NewConsumer(ctx, client.ConsumerConfig{Group: "billing", Topics: []string{"orders"}})
recs, err := k.Poll(ctx)      // process recs, then:
err = k.Commit(ctx)           // at-least-once
```

- `Client`: `New`, `Close`, `Metadata`, `CreateTopic`, `Reassign`, `Status`, `Ping`, `ListOffset`, `PartitionCount`.
  The client caches topic metadata for 30 seconds and drops the cache on any failed request.
  Errors from a broker are `*client.Error` with a `Code`; `errors.Is(err, cluster.ErrTopicExists)` style checks work through `ErrCode`, and `Error.Retriable()` reports whether a retry can help.
- `Producer`: per-partition batching (`Linger` 5 ms, `BatchBytes` 256 KiB, `BatchRecords` 1000), one batch in flight per partition so order is preserved, compression (`CompressFlate`, `CompressGzip`), `Acks` (`AcksAll` default, set others with `SetAcks`), `Idempotent`, bounded buffer (`BufferBytes` 32 MiB) that either blocks (`Block: true`) or returns `ErrBufferFull`, `Delivery` timeout (30 s) after which the callback gets a `*DeliveryError`. A message above `MaxMessageBytes` (1 MiB) is rejected at `Send`. Keyed messages go to `HashPartitioner(key)` (FNV-1a); keyless messages stick to one partition per batch and rotate.
- `Consumer`: standalone (`Assign`) or group (`Group` + `Topics`; `range`, `roundrobin`, `sticky` assignors); heartbeats and rejoin happen in the background; `OnAssigned` and `OnRevoked` run around a rebalance; `Seek`, `Pause`, `Resume`, `Position`, `Commit`, `CommitOffsets`, `Committed`; `StartFrom` (`Earliest` or `Latest`) applies without a committed offset and after an offset reset; fetching pauses when `BufferBytes` (16 MiB) of records are waiting to be polled. `Commit` after a rebalance returns `ErrRebalanced`.

Delivery semantics are in ADR 0007: at least once, bounded idempotence, no exactly-once claim.

## Stream processing (`streamforge/streams`)

Stateless stages: `Filter`, `Map`, `FlatMap`, `Rekey`, `Chain` over `Event[V]`.

Windows: `Tumbling(size)`, `Sliding(size, slide)`, `Session(gap)`; a `Window` is `[Start, End)` in Unix milliseconds. A `Windower[K, V, A]` takes an `Aggregator[V, A]` (built in: `Count`, `Sum`, `Min`, `Max`, `Avg`; write your own with `Init`, `Add`, `Merge`) and a `WindowConfig{Assigner, AllowedLateness}`:

- `Add(key, value, eventTimeMs) bool` returns false for an event too late for every window it belongs to.
- `Advance(watermarkMs) []Output` returns windows whose end is not after the watermark and that have not been emitted, and refinements of emitted windows that late events changed (`Refinement: true`). A window is dropped when its end plus the allowed lateness is not after the watermark. An extended session window is emitted again when the watermark passes its new end.
- `Snapshot` and `Restore` serialise state with `encoding/json`; `K` and `A` must be JSON encodable.

Watermarks: `WatermarkTracker` takes the highest event time per partition minus the out of orderness bound, then the minimum over partitions, and never moves back. A partition that has delivered nothing holds the watermark back until it is marked idle (`SetIdle`, or silent for `IdleAfter` of wall clock).

Running a job: implement `Processor` (or use `WindowedJob`, which adapts a `Windower` with `Decode` and `Encode` functions) and run it:

```go
r, _ := streams.NewRunner(streams.Config{Client: c, Job: "clicks-per-user", Topics: []string{"clicks"},
        OutOfOrderness: 5 * time.Second, DeadLetterTopic: "clicks.dead", CheckpointReplication: 3}, job)
err := r.Run(ctx)   // returns nil after ctx is cancelled and the final checkpoint is written
```

`Config` also has `CheckpointTopic`, `CheckpointEvery` (records, 1000), `CheckpointInterval` (5 s), `IdleAfter`, `Replay` (ignore the checkpoint and recompute from the earliest offsets), and `ProducerBufferBytes` (1 MiB). `Runner.Stats()` returns processed, emitted, dead-lettered, late, checkpoint and backpressure-wait counters. Guarantees and limits: ADR 0008 and LIMITATIONS.md.
