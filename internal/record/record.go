// Package record defines the on-disk and on-wire record batch format.
//
// A batch is the unit of replication, storage and checksumming. Layout of an
// encoded batch (all fixed-width integers big endian):
//
//	off  size field
//	  0     8 baseOffset       offset of the first record (assigned by the log)
//	  8     4 length           number of bytes that follow this field
//	 12     4 crc              CRC-32C of every byte of the batch except these four
//	 16     1 magic            format version, currently 1
//	 17     1 attributes       bits 0-1 compression codec, bit 2 control batch
//	 18     4 count            number of records in the payload
//	 22     4 lastOffsetDelta  offset of the last covered record minus baseOffset
//	 26     8 firstTimestamp   milliseconds
//	 34     8 maxTimestamp     milliseconds
//	 42     8 appendTime       broker clock in milliseconds when the batch was proposed
//	 50     8 producerID       0 when the producer is not idempotent
//	 58     4 baseSeq          first sequence number of the producer in this batch
//	 62     8 raftIndex        replication-log index that produced this batch (0 if none)
//	 70     n payload          records, optionally compressed
//
// Every byte of the batch other than the checksum field itself is covered by
// the CRC, base offset and length included, so a torn or corrupted header is
// detected exactly like a corrupted payload. Assign recomputes the checksum
// when the log stamps the real base offset.
package record

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sync"
)

const (
	Magic        = 1
	HeaderSize   = 70
	lengthOffset = 8
	crcOffset    = 12
	bodyOffset   = 16
	// MaxBatchBytes bounds the size of a single encoded or decompressed batch.
	MaxBatchBytes = 32 << 20
	// MaxRecordsPerBatch bounds the record count of a batch.
	MaxRecordsPerBatch = 1 << 20
)

// Codec is a payload compression codec.
type Codec uint8

const (
	None Codec = iota
	Flate
	Gzip
)

func (c Codec) String() string {
	switch c {
	case None:
		return "none"
	case Flate:
		return "flate"
	case Gzip:
		return "gzip"
	}
	return fmt.Sprintf("codec(%d)", uint8(c))
}

// ParseCodec converts a configuration string to a Codec.
func ParseCodec(s string) (Codec, error) {
	switch s {
	case "", "none":
		return None, nil
	case "flate":
		return Flate, nil
	case "gzip":
		return Gzip, nil
	}
	return None, fmt.Errorf("record: unknown codec %q", s)
}

const attrControl = 1 << 2

var (
	// ErrShort means the buffer does not hold a complete batch.
	ErrShort = errors.New("record: short buffer")
	// ErrCorrupt means the bytes are not a valid batch.
	ErrCorrupt = errors.New("record: corrupt batch")
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// batchSum is the checksum of a batch of total bytes: CRC-32C over every byte
// except the checksum field itself, so the base offset and the length are
// protected as well as the body. (An earlier layout left the base offset
// outside the checksum; a flipped bit there was served to readers.)
func batchSum(b []byte, total int) uint32 {
	return crc32.Update(crc32.Checksum(b[:crcOffset], castagnoli), castagnoli, b[bodyOffset:total])
}

// Header is a record of the fixed batch header fields.
type Header struct {
	BaseOffset      int64
	Length          uint32
	CRC             uint32
	Codec           Codec
	Control         bool
	Count           uint32
	LastOffsetDelta uint32
	FirstTimestamp  int64
	MaxTimestamp    int64
	AppendTime      int64
	ProducerID      int64
	BaseSeq         int32
	RaftIndex       uint64
}

// Total is the size of the whole encoded batch.
func (h Header) Total() int { return 12 + int(h.Length) }

// LastOffset is the offset of the last offset covered by the batch.
func (h Header) LastOffset() int64 { return h.BaseOffset + int64(h.LastOffsetDelta) }

// KV is a record header (key/value metadata).
type KV struct {
	Key   string
	Value []byte
}

// Record is a single event. A nil Value is a tombstone.
type Record struct {
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
	Headers   []KV
}

// Batch is the decoded form of an encoded batch.
type Batch struct {
	Header
	Records []Record
}

// ReadHeader parses the fixed header without verifying the CRC.
func ReadHeader(b []byte) (Header, error) {
	var h Header
	if len(b) < HeaderSize {
		return h, ErrShort
	}
	h.BaseOffset = int64(binary.BigEndian.Uint64(b[0:]))
	h.Length = binary.BigEndian.Uint32(b[8:])
	h.CRC = binary.BigEndian.Uint32(b[12:])
	if b[16] != Magic {
		return h, fmt.Errorf("%w: magic %d", ErrCorrupt, b[16])
	}
	if h.Length < HeaderSize-12 || h.Length > MaxBatchBytes {
		return h, fmt.Errorf("%w: length %d", ErrCorrupt, h.Length)
	}
	attr := b[17]
	h.Codec = Codec(attr & 3)
	h.Control = attr&attrControl != 0
	h.Count = binary.BigEndian.Uint32(b[18:])
	h.LastOffsetDelta = binary.BigEndian.Uint32(b[22:])
	h.FirstTimestamp = int64(binary.BigEndian.Uint64(b[26:]))
	h.MaxTimestamp = int64(binary.BigEndian.Uint64(b[34:]))
	h.AppendTime = int64(binary.BigEndian.Uint64(b[42:]))
	h.ProducerID = int64(binary.BigEndian.Uint64(b[50:]))
	h.BaseSeq = int32(binary.BigEndian.Uint32(b[58:]))
	h.RaftIndex = binary.BigEndian.Uint64(b[62:])
	if h.Codec > Gzip || h.Count > MaxRecordsPerBatch {
		return h, fmt.Errorf("%w: codec %d count %d", ErrCorrupt, h.Codec, h.Count)
	}
	return h, nil
}

// Verify checks that b holds a complete batch with a valid checksum and returns
// its header. It does not decompress.
func Verify(b []byte) (Header, error) {
	h, err := ReadHeader(b)
	if err != nil {
		return h, err
	}
	if len(b) < h.Total() {
		return h, ErrShort
	}
	if batchSum(b, h.Total()) != h.CRC {
		return h, fmt.Errorf("%w: checksum mismatch", ErrCorrupt)
	}
	return h, nil
}

// Assign rewrites the base offset, the append time and the raft index of an
// already encoded batch in place and recomputes the checksum. b must be exactly
// one verified batch.
func Assign(b []byte, baseOffset int64, appendTime int64, raftIndex uint64) {
	binary.BigEndian.PutUint64(b[0:], uint64(baseOffset))
	binary.BigEndian.PutUint64(b[42:], uint64(appendTime))
	binary.BigEndian.PutUint64(b[62:], raftIndex)
	total := 12 + int(binary.BigEndian.Uint32(b[8:]))
	binary.BigEndian.PutUint32(b[crcOffset:], batchSum(b, total))
}

// Decode parses and verifies one batch from the front of b and returns it with
// the number of bytes consumed. It returns ErrShort for an incomplete buffer
// and an error wrapping ErrCorrupt for malformed content.
func Decode(b []byte) (*Batch, int, error) {
	h, err := Verify(b)
	if err != nil {
		return nil, 0, err
	}
	payload := b[HeaderSize:h.Total()]
	if h.Codec != None {
		payload, err = decompress(h.Codec, payload)
		if err != nil {
			return nil, 0, fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
	}
	recs, err := decodeRecords(payload, h)
	if err != nil {
		return nil, 0, err
	}
	return &Batch{Header: h, Records: recs}, h.Total(), nil
}

func decodeRecords(p []byte, h Header) ([]Record, error) {
	if uint64(h.Count)*4 > uint64(len(p)) {
		return nil, fmt.Errorf("%w: count %d exceeds payload", ErrCorrupt, h.Count)
	}
	recs := make([]Record, 0, h.Count)
	r := reader{b: p}
	for i := uint32(0); i < h.Count; i++ {
		var rec Record
		od := r.varint()
		td := r.varint()
		rec.Offset = h.BaseOffset + od
		rec.Timestamp = h.FirstTimestamp + td
		rec.Key = r.bytes()
		rec.Value = r.bytes()
		nh := r.uvarint()
		if nh > uint64(len(p)) {
			return nil, fmt.Errorf("%w: header count", ErrCorrupt)
		}
		for j := uint64(0); j < nh; j++ {
			kl := r.uvarint()
			k := r.take(kl)
			v := r.bytes()
			rec.Headers = append(rec.Headers, KV{Key: string(k), Value: v})
		}
		if r.err != nil {
			return nil, fmt.Errorf("%w: %v", ErrCorrupt, r.err)
		}
		if od < 0 || od > int64(h.LastOffsetDelta) {
			return nil, fmt.Errorf("%w: offset delta %d", ErrCorrupt, od)
		}
		recs = append(recs, rec)
	}
	if r.pos != len(p) {
		return nil, fmt.Errorf("%w: %d trailing bytes", ErrCorrupt, len(p)-r.pos)
	}
	return recs, nil
}

type reader struct {
	b   []byte
	pos int
	err error
}

func (r *reader) fail(msg string) {
	if r.err == nil {
		r.err = errors.New(msg)
	}
}

func (r *reader) varint() int64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Varint(r.b[r.pos:])
	if n <= 0 {
		r.fail("bad varint")
		return 0
	}
	r.pos += n
	return v
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b[r.pos:])
	if n <= 0 {
		r.fail("bad uvarint")
		return 0
	}
	r.pos += n
	return v
}

func (r *reader) take(n uint64) []byte {
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.b)-r.pos) {
		r.fail("truncated field")
		return nil
	}
	out := r.b[r.pos : r.pos+int(n)]
	r.pos += int(n)
	return out
}

// bytes reads a length-prefixed byte string where length -1 means nil.
func (r *reader) bytes() []byte {
	n := r.varint()
	if r.err != nil {
		return nil
	}
	if n == -1 {
		return nil
	}
	if n < 0 {
		r.fail("negative length")
		return nil
	}
	b := r.take(uint64(n))
	if r.err != nil {
		return nil
	}
	return append(make([]byte, 0, len(b)), b...)
}

// Encode serialises the batch. Records must carry strictly increasing absolute
// offsets; BaseOffset and the count are derived from them. LastOffsetDelta is
// raised to cover the last record but never lowered, which lets compaction keep
// the original offset span of a batch whose tail records were removed.
func Encode(b *Batch) ([]byte, error) {
	if len(b.Records) > MaxRecordsPerBatch {
		return nil, fmt.Errorf("record: %d records exceeds limit", len(b.Records))
	}
	h := b.Header
	if len(b.Records) > 0 {
		h.BaseOffset = b.Records[0].Offset
		h.FirstTimestamp = b.Records[0].Timestamp
		h.MaxTimestamp = h.FirstTimestamp
		for _, r := range b.Records {
			if r.Timestamp < h.FirstTimestamp {
				h.FirstTimestamp = r.Timestamp
			}
			if r.Timestamp > h.MaxTimestamp {
				h.MaxTimestamp = r.Timestamp
			}
		}
		last := uint32(b.Records[len(b.Records)-1].Offset - h.BaseOffset)
		if last > h.LastOffsetDelta {
			h.LastOffsetDelta = last
		}
	}
	h.Count = uint32(len(b.Records))
	var body bytes.Buffer
	var tmp [binary.MaxVarintLen64]byte
	putV := func(v int64) { body.Write(tmp[:binary.PutVarint(tmp[:], v)]) }
	putU := func(v uint64) { body.Write(tmp[:binary.PutUvarint(tmp[:], v)]) }
	putB := func(p []byte) {
		if p == nil {
			putV(-1)
			return
		}
		putV(int64(len(p)))
		body.Write(p)
	}
	prev := int64(-1)
	for _, r := range b.Records {
		if r.Offset <= prev {
			return nil, errors.New("record: offsets must be strictly increasing")
		}
		prev = r.Offset
		putV(r.Offset - h.BaseOffset)
		putV(r.Timestamp - h.FirstTimestamp)
		putB(r.Key)
		putB(r.Value)
		putU(uint64(len(r.Headers)))
		for _, kv := range r.Headers {
			putU(uint64(len(kv.Key)))
			body.WriteString(kv.Key)
			putB(kv.Value)
		}
	}
	payload := body.Bytes()
	if h.Codec != None && len(payload) > 0 {
		var err error
		payload, err = compress(h.Codec, payload)
		if err != nil {
			return nil, err
		}
	} else if len(payload) == 0 {
		h.Codec = None
	}
	total := HeaderSize + len(payload)
	if total > MaxBatchBytes {
		return nil, fmt.Errorf("record: batch of %d bytes exceeds limit", total)
	}
	out := make([]byte, total)
	binary.BigEndian.PutUint64(out[0:], uint64(h.BaseOffset))
	binary.BigEndian.PutUint32(out[8:], uint32(total-12))
	out[16] = Magic
	attr := byte(h.Codec) & 3
	if h.Control {
		attr |= attrControl
	}
	out[17] = attr
	binary.BigEndian.PutUint32(out[18:], h.Count)
	binary.BigEndian.PutUint32(out[22:], h.LastOffsetDelta)
	binary.BigEndian.PutUint64(out[26:], uint64(h.FirstTimestamp))
	binary.BigEndian.PutUint64(out[34:], uint64(h.MaxTimestamp))
	binary.BigEndian.PutUint64(out[42:], uint64(h.AppendTime))
	binary.BigEndian.PutUint64(out[50:], uint64(h.ProducerID))
	binary.BigEndian.PutUint32(out[58:], uint32(h.BaseSeq))
	binary.BigEndian.PutUint64(out[62:], h.RaftIndex)
	copy(out[HeaderSize:], payload)
	binary.BigEndian.PutUint32(out[crcOffset:], batchSum(out, total))
	return out, nil
}

var flatePool = sync.Pool{New: func() any { w, _ := flate.NewWriter(io.Discard, flate.BestSpeed); return w }}

func compress(c Codec, p []byte) ([]byte, error) {
	var out bytes.Buffer
	switch c {
	case Flate:
		w := flatePool.Get().(*flate.Writer)
		w.Reset(&out)
		if _, err := w.Write(p); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
		flatePool.Put(w)
	case Gzip:
		w, _ := gzip.NewWriterLevel(&out, gzip.BestSpeed)
		if _, err := w.Write(p); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("record: cannot compress with %v", c)
	}
	return out.Bytes(), nil
}

func decompress(c Codec, p []byte) ([]byte, error) {
	var r io.Reader
	switch c {
	case Flate:
		fr := flate.NewReader(bytes.NewReader(p))
		defer fr.Close()
		r = fr
	case Gzip:
		gr, err := gzip.NewReader(bytes.NewReader(p))
		if err != nil {
			return nil, err
		}
		defer gr.Close()
		r = gr
	default:
		return nil, fmt.Errorf("record: cannot decompress %v", c)
	}
	out, err := io.ReadAll(io.LimitReader(r, MaxBatchBytes+1))
	if err != nil {
		return nil, err
	}
	if len(out) > MaxBatchBytes {
		return nil, errors.New("decompressed batch exceeds limit")
	}
	return out, nil
}

// NewBatch builds a batch from records whose offsets are 0..n-1 relative to the
// eventual base offset. It is the form produced by clients before the log
// assigns real offsets.
func NewBatch(recs []Record, codec Codec) *Batch {
	b := &Batch{Records: make([]Record, len(recs))}
	b.Codec = codec
	for i, r := range recs {
		r.Offset = int64(i)
		b.Records[i] = r
	}
	return b
}
