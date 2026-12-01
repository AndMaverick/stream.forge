# Troubleshooting

| Symptom | Likely cause | Check and fix |
|---|---|---|
| `streamforged` exits at once with `refusing to start without authentication` | no `-auth-file` and no `-insecure-anonymous` | provide an auth file (docs/API.md) |
| exits with `a multi-broker cluster needs an auth configuration` | `-insecure-anonymous` with more than one peer | brokers need a cluster key to authenticate each other; use an auth file |
| exits with `-peers must include this broker` | the `-peers` list lacks `id=...` for this `-id` | add the entry; the list must be identical on all brokers apart from `-id` |
| `address already in use` | another process or an old broker holds the port | `ss -ltnp`; stop it |
| clients get `auth` / `authentication failed` | wrong user or secret, or a server that does not know the secret (the client verifies the server) | check the user in the auth file; `SF_USER`, `SF_SECRET` or `-secret-file` |
| clients get `forbidden` | the user's rules do not allow the operation on that resource | fix the `allow` and `resources` entries; `status` and `create_topic` need `admin` |
| `tls: failed to verify certificate` between brokers | peer certificate does not name the peer host | issue certificates for the names in `-peers`, or set `-tls-server-name` |
| `unavailable` for a short time after start | the broker is learning metadata or electing leaders (retriable) | wait for `/readyz`; the client retries by itself |
| producer errors `not_leader` that persist | stale client metadata after a leader change | the client refreshes on failure; if it persists, check `sfctl metadata T` for a leader of -1 (no majority for that partition) |
| `unknown_topic` that persists | the topic does not exist | `sfctl topics list` |
| `invalid_replication` on create | replication factor above the number of brokers, or zero | use `-rf` at most the broker count |
| `message_too_large` | record above the producer's `MaxMessageBytes` (1 MiB) or the broker's batch limit (4 MiB) | split the payload |
| `overloaded` / `throttled` | load shedding or rate limit | slow the producer; see OPERATIONS.md |
| consumer sees records twice | at-least-once: records after the last commit are redelivered after a crash or rebalance | make processing idempotent (ADR 0007) |
| consumer `illegal_generation` on commit (`ErrRebalanced`) | the group rebalanced while the consumer was processing | re-poll; commit after processing the new assignment |
| `offset_out_of_range` | the offset was deleted by retention, or lies beyond the end | the consumer resets to `StartFrom`; check `Resets()` |
| `/readyz` 503 `no controller` | the metadata group has no leader (no majority) | bring brokers back; check logs for election messages |
| `/readyz` 503 `replica degraded` | a partition log is behind its Raft snapshot or damaged | "Damaged replica" in OPERATIONS.md |
| slow produce (`acks=all`) | fsync latency of the disks, or a slow follower | check disk latency; docs/BENCHMARKS.md shows what to expect on a known machine |
| `sfctl` hangs | brokers unreachable or no majority; the default timeout is 15 s per request | `sfctl -timeout 5s ping ADDR` per broker |
| stream job restarts from the beginning | `Replay` set, or its checkpoint topic or key changed | check `Config.Job`, `CheckpointTopic`; `Runner.Stats().Restored` |
| window results missing | the watermark has not passed the window end: one source partition is silent | send data to every partition, or set `IdleAfter`; see docs/API.md |

If the cause is not in this table: collect `sfctl status` from every broker,
`sfctl metadata`, the `/metrics` of each broker and the logs around the event.
