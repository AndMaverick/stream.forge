# ADR 0005: Segmented log with a checksum over everything and an advisory index

Status: accepted. The byte layout is in docs/ON_DISK_FORMAT.md.

## Context

A defect found in this project: a batch checksum that did not cover the base
offset let a corrupted offset pass validation.

## Decision

- The unit of storage, replication and checksumming is the record batch. The
  CRC-32C covers every byte of the batch except the CRC field itself, including the
  base offset and the length.
- A segment is `<base>.log` (batches back to back) plus `<base>.idx` (a sparse
  index). The index is advisory: it is validated on open and rebuilt if wrong, and
  every read verifies the CRC of the batches it returns.
- Recovery cuts a segment at the first damaged batch and reports it. A periodic
  scrub (interval `-scrub-interval`) finds dormant damage and stops the affected
  replica (fail-stop) so that it is repaired from another replica.

## Consequences

- Corruption is detected, not repaired in place. Repair is an operator action:
  reassign the partition away from the damaged broker and back (OPERATIONS.md).
- Compression is per batch, so a fetch can return stored batches without
  decompressing them.
