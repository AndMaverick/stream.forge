// Package codec provides the small binary reader and writer used by the wire
// protocol, the replication messages and the replicated metadata commands.
// Integers are big endian. The reader is sticky: after the first error every
// accessor returns a zero value, and Err reports the error.
package codec

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// ErrShort is returned when a message ends before a field is complete.
var ErrShort = errors.New("codec: truncated message")

// ErrTooLarge is returned when a length prefix exceeds the remaining input.
var ErrTooLarge = errors.New("codec: length exceeds message")

// Writer appends encoded values to Buf.
type Writer struct{ Buf []byte }

func (w *Writer) U8(v uint8)   { w.Buf = append(w.Buf, v) }
func (w *Writer) U16(v uint16) { w.Buf = binary.BigEndian.AppendUint16(w.Buf, v) }
func (w *Writer) U32(v uint32) { w.Buf = binary.BigEndian.AppendUint32(w.Buf, v) }
func (w *Writer) U64(v uint64) { w.Buf = binary.BigEndian.AppendUint64(w.Buf, v) }
func (w *Writer) I32(v int32)  { w.U32(uint32(v)) }
func (w *Writer) I64(v int64)  { w.U64(uint64(v)) }
func (w *Writer) Bool(v bool) {
	if v {
		w.U8(1)
	} else {
		w.U8(0)
	}
}

// Bytes writes a 32-bit length followed by the bytes. A nil slice and an empty
// slice are both encoded with length zero.
func (w *Writer) Bytes(b []byte) { w.U32(uint32(len(b))); w.Buf = append(w.Buf, b...) }
func (w *Writer) Str(s string)   { w.U32(uint32(len(s))); w.Buf = append(w.Buf, s...) }

// Reader decodes values from B.
type Reader struct {
	B   []byte
	Pos int
	err error
}

// NewReader returns a Reader over b.
func NewReader(b []byte) *Reader { return &Reader{B: b} }

// Err returns the first decoding error.
func (r *Reader) Err() error { return r.err }

// Remaining is the number of undecoded bytes.
func (r *Reader) Remaining() int { return len(r.B) - r.Pos }

func (r *Reader) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *Reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || n > len(r.B)-r.Pos {
		r.fail(ErrShort)
		return nil
	}
	out := r.B[r.Pos : r.Pos+n]
	r.Pos += n
	return out
}

func (r *Reader) U8() uint8 {
	b := r.take(1)
	if b == nil {
		return 0
	}
	return b[0]
}

func (r *Reader) U16() uint16 {
	b := r.take(2)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint16(b)
}

func (r *Reader) U32() uint32 {
	b := r.take(4)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint32(b)
}

func (r *Reader) U64() uint64 {
	b := r.take(8)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func (r *Reader) I32() int32 { return int32(r.U32()) }
func (r *Reader) I64() int64 { return int64(r.U64()) }
func (r *Reader) Bool() bool { return r.U8() != 0 }

// Bytes reads a length-prefixed byte string and returns a copy.
func (r *Reader) Bytes() []byte {
	n := r.U32()
	if r.err != nil {
		return nil
	}
	if uint64(n) > uint64(r.Remaining()) {
		r.fail(ErrTooLarge)
		return nil
	}
	b := r.take(int(n))
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}

// BytesNoCopy is like Bytes but aliases the input buffer.
func (r *Reader) BytesNoCopy() []byte {
	n := r.U32()
	if r.err != nil {
		return nil
	}
	if uint64(n) > uint64(r.Remaining()) {
		r.fail(ErrTooLarge)
		return nil
	}
	return r.take(int(n))
}

// BytesNoCopyN returns the next n raw bytes (no length prefix), aliasing the input.
func (r *Reader) BytesNoCopyN(n int) []byte { return r.take(n) }

func (r *Reader) Str() string { return string(r.BytesNoCopy()) }

// Count reads a 32-bit element count and checks it against the remaining input
// assuming each element needs at least minElem bytes.
func (r *Reader) Count(minElem int) int {
	n := r.U32()
	if r.err != nil {
		return 0
	}
	if minElem < 1 {
		minElem = 1
	}
	if uint64(n)*uint64(minElem) > uint64(r.Remaining()) {
		r.fail(fmt.Errorf("%w: count %d", ErrTooLarge, n))
		return 0
	}
	return int(n)
}

// Done reports an error if the input was not fully consumed.
func (r *Reader) Done() error {
	if r.err != nil {
		return r.err
	}
	if r.Remaining() != 0 {
		return fmt.Errorf("codec: %d trailing bytes", r.Remaining())
	}
	return nil
}
