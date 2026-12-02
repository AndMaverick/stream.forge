# On-disk format

All fixed-width integers are big endian.

## Data directory

```
<data>/
  meta/raft/raft.wal                    metadata group write-ahead log
  partitions/<topic>/<n>/raft/raft.wal  partition Raft write-ahead log
  partitions/<topic>/<n>/log/<base>.log segment: record batches back to back
  partitions/<topic>/<n>/log/<base>.idx segment index
```

`<base>` is the offset of the segment's first record as 20 decimal digits,
zero padded. Files are created with mode 0600 and directories 0700.

## Record batch (`internal/record`)

```
off  size field
  0     8 baseOffset       offset of the first record (assigned by the log)
  8     4 length           number of bytes that follow this field
 12     4 crc              CRC-32C (Castagnoli) of every byte of the batch except these four
 16     1 magic            format version, currently 1
 17     1 attributes       bits 0-1 compression codec (0 none, 1 flate, 2 gzip), bit 2 control batch
 18     4 count            number of records in the payload
 22     4 lastOffsetDelta  offset of the last covered record minus baseOffset
 26     8 firstTimestamp   milliseconds
 34     8 maxTimestamp     milliseconds
 42     8 appendTime       broker clock in milliseconds when the batch was proposed
 50     8 producerID       0 when the producer is not idempotent
 58     4 baseSeq          first sequence number of the producer in this batch
 62     8 raftIndex        replication log index that produced this batch (0 if none)
 70     n payload          records, optionally compressed as one block
```

The header is 70 bytes. Each record in the (decompressed) payload is:
varint offset delta, varint timestamp delta (from `firstTimestamp`),
length-prefixed key, length-prefixed value, uvarint header count, then per
header a uvarint key length, the key bytes and a length-prefixed value. A nil
value is a tombstone. The reader rejects a record count larger than the payload,
offset deltas outside `0..lastOffsetDelta`, and trailing bytes.

The checksum covered bytes 16 to the end of the batch until commit cad5f90, which
extended it to every byte except the checksum field (the base offset was previously
unprotected). The magic byte stayed 1, so a batch written before that commit is
reported as corrupt by the current reader. See docs/EVOLUTION.md section 5.2 and
`tools/compatcheck.sh`.

## Segment index

A sparse index in 16-byte entries: `relative offset u32`, `file position u32`,
`running maximum batch timestamp i64`. It is advisory: it is validated when the
segment opens and rebuilt from the log when its size or content is wrong, and every
read verifies the CRC of the batches it returns. A segment rolls when the active
one would exceed `SegmentBytes` (64 MiB default).

## Raft write-ahead log (`internal/raft/storage.go`)

Records are framed as `len u32, crc32c u32, type u8, body`; the CRC covers type and
body. Types carry hard state (term and vote), appended entries, truncations,
and snapshot metadata. A torn tail is detected by length or checksum and cut on
open. Compaction rewrites the file atomically (write, sync, rename, sync the
directory).

## Checkpoint of a partition replica

A small JSON record (`applied_index`, `end_offset`) ties the Raft applied index to
the segment log end so that a replica whose segment log is behind its Raft snapshot
is marked degraded and not served until repaired.
