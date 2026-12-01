# ADR 0007: At-least-once delivery, bounded idempotence, no exactly-once claim

Status: accepted.

## Decision

- `acks=all` is the default and the only level with a durability claim: the
  record is on a majority and fsynced when it is acknowledged. `acks=leader` and
  `acks=none` can lose acknowledged records and are for callers who accept that.
- A producer retries a batch whose outcome it does not know, so without
  idempotence a record can be stored twice.
- An idempotent producer sends a producer id and a base sequence with each batch;
  the broker keeps the last batch per producer per partition and recognises a
  retry of it. That covers retries within one producer process while the broker
  still holds the state.
- Consumers commit offsets after processing: at-least-once.

## Consequences

- Exactly-once is not claimed anywhere. A producer that restarts gets a new id
  and loses deduplication across the restart. The state of idle producers is not
  expired yet (LIMITATIONS.md).
- The test `TestRetryAfterLostResponse` in `client/client_test.go` documents both
  behaviours: a lost response gives two copies without idempotence and one with it.
