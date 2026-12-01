# Wire protocol reference

The authoritative definitions are the `Encode*` and `Decode*` functions in
`internal/wire/messages.go` and the handshake in `internal/wire/auth.go`; this
document describes them. Protocol version: 1 (`version` constant), magic `SFG1`.
The protocol is internal to this repository's client and broker; there is no
compatibility promise to third-party clients.

## Primitive types

All integers are big endian. `i32`, `i64`, `u16`, `u32`, `u64` are fixed width;
`bool` is one byte (0 or 1). `bytes` and `str` are a `u32` length followed by
that many bytes. A list is a `u32` count followed by its elements. `tp` is
`str topic, i32 partition`. A decoder rejects truncated input, trailing bytes, a
count that cannot fit in the remaining bytes, and a length above the frame limit.

## Frames

Every message in both directions is a frame: `u32 length` then `length` payload
bytes. The receiver checks the length against its limit (default 64 MiB,
`wire.DefaultMaxFrame`) before allocating. Handshake frames are limited to 4096
bytes.

## Handshake

1. Server sends a frame: `"SFG1"` (4 bytes), `u8 version`, `i32 broker id`,
   `bool auth required`, `bytes nonce` (32 random bytes).
2. Client sends a frame: `u8 kind` (0 client, 1 broker peer), `str user`,
   `i32 peer id`, `bytes client nonce` (32 random bytes), `bytes mac`.
   `mac = HMAC-SHA-256(key, parts)` where each part is length-prefixed with a
   `u32` and the parts are `"sf-client-v1"`, `kind`, `user`, `peer id (4 bytes)`,
   server nonce, client nonce. `key` is the user's secret (clients) or the cluster
   key (peers); a secret that is valid hex of at least 16 bytes is decoded, any
   other secret is used as its UTF-8 bytes. Without credentials `mac` is empty.
3. Server replies: `bool ok`, `bytes proof` where
   `proof = HMAC-SHA-256(key, "sf-server-v1", server nonce, client nonce)`.
   The client verifies the proof when the server requires authentication, so a
   client only continues with a server that knows the secret.

An unknown user does the same HMAC work as a known one, so response time does
not reveal which names exist. Anonymous clients are admitted only by a broker
started with `-insecure-anonymous`; anonymous peers are never admitted.

## Client requests and responses

Request payload: `u8 api key`, `u32 correlation id`, body. Response payload:
`u32 correlation id`, body. Responses may arrive in any order; the client matches
them by correlation id. At most `MaxInflight` (512) requests per connection are
in flight, and a connection whose queued responses exceed `ConnQueue` (1024) is
closed. Peer connections carry unanswered broker to broker Raft messages and are
not part of the client protocol.

| Key | API | Needs | Sent to |
|---|---|---|---|
| 1 | produce | `produce` on topic | partition leader |
| 2 | fetch | `consume` on topic | partition leader |
| 3 | list_offsets | `consume` on topic | partition leader |
| 4 | metadata | any authenticated user; only topics on which the user has `consume`, `produce` or `admin` are listed | any broker |
| 5 | create_topic | `admin` on the topic name | controller |
| 6 | reassign | `admin` on the topic | controller |
| 7 | join_group | `group` on the group name and `consume` on every subscribed topic | controller |
| 8 | heartbeat | `group` on the group name | controller |
| 9 | leave_group | `group` on the group name | controller |
| 10 | commit | `group` on the group name and `consume` on every topic committed | controller |
| 11 | fetch_offsets | `group` on the group name and `consume` on every topic asked | controller |
| 12 | alloc_pid | `produce` on at least one resource | controller |
| 13 | status | `admin` on `*` | the broker asked |
| 14 | ping | none | any broker |

Responses that depend on leadership carry the error `not_leader` or
`not_controller` and a hint of the current leader, and the client retries after
refreshing metadata. Every response body that has an error starts with `u16 err`
(codes below).

### Bodies

```
produce req   : str topic, i32 partition, u8 acks (0 none, 1 leader, 0xFF all), str client id, bytes batch
produce resp  : u16 err, i64 base offset (-1 if unknown), i32 leader, bool duplicate, i32 throttle ms
fetch req     : str topic, i32 partition, i64 offset, i32 max bytes, i32 max wait ms, str client id
fetch resp    : u16 err, i32 leader, i64 log start, i64 high water, i64 next offset,
                i32 throttle ms, i64 start offset (valid with offset_out_of_range), bytes batches
list_offsets  : req str topic, i32 partition, i64 spec (-2 earliest, -1 latest, >=0 timestamp ms)
                resp u16 err, i32 leader, i64 offset
metadata req  : list of str topic (empty: all)
metadata resp : i32 controller, list of (i32 id, str addr, bool alive),
                list of (str name, u16 err, topic config, list of
                (i32 id, i32 leader, u64 term, list i32 replicas, list i32 target))
topic config  : i32 partitions, i32 replication factor, i64 retention ms, i64 retention bytes,
                i64 segment bytes, bool compact, i64 delete retention ms
create_topic  : req str name, topic config; resp u16 err, i32 controller
reassign      : req str topic, i32 partition, list i32 target; resp u16 err, i32 controller
join_group    : req str group, str member (empty: broker assigns), list str topics, i64 session ms, str assignor
                resp u16 err, i32 controller, str member, i32 generation, list tp assignment
heartbeat / leave_group : req str group, str member, i32 generation; resp u16 err, i32 controller, i32 generation
commit        : req str group, str member, i32 generation (-1 standalone), list of (tp, i64 offset)
                resp as heartbeat
fetch_offsets : req str group, list tp; resp u16 err, i32 controller, list of (tp, i64 offset; -1 none)
alloc_pid     : req empty; resp u16 err, i32 controller, i64 producer id
status        : req empty; resp the broker's local state (id, controller, metadata term and applied index,
                counters, per partition role, term, commit, applied, log start and end, bytes, segments,
                degraded, offline, voters, learners); an unauthorised caller receives an empty status
ping          : req empty; resp empty
```

The `batch` of a produce request is one record batch in the on-disk format
(docs/ON_DISK_FORMAT.md) with base offset 0; the leader assigns the real base
offset. The `batches` of a fetch response are stored batches, returned without
decoding.

## Error codes

| Code | Name | Retriable | Meaning |
|---|---|---|---|
| 0 | none | | success |
| 1 | unknown_topic | | topic does not exist (or metadata not yet current: the broker answers `unavailable` instead while its copy is stale) |
| 2 | unknown_partition | | partition number out of range |
| 3 | not_leader | yes | this broker does not lead the partition |
| 4 | not_controller | yes | this broker is not the metadata leader |
| 5 | offset_out_of_range | | fetch offset outside the log; response carries `start offset` |
| 6 | overloaded | yes | load shedding |
| 7 | invalid_request | | malformed or invalid arguments |
| 8 | illegal_generation | | stale group generation |
| 9 | unknown_member | | member not in the group (expired) |
| 10 | not_assigned | | partition not assigned to this member |
| 11 | out_of_order_sequence | | idempotent producer sequence mismatch |
| 12 | corrupt | | stored data failed its checksum |
| 13 | storage | yes | I/O error |
| 14 | timeout | yes | |
| 15 | topic_exists | | |
| 16 | invalid_replication | | replication factor or target set invalid |
| 17 | shutting_down | yes | |
| 18 | message_too_large | | |
| 19 | throttled | yes | produce rate limit; `throttle ms` gives the wait |
| 20 | proposal_lost | yes | leadership changed while the batch was in flight; outcome unknown |
| 21 | unavailable | yes | no leader or metadata not ready |
| 22 | auth | | |
| 23 | forbidden | | ACL denies the operation |
| 24 | in_progress | | a reassignment is already running |
