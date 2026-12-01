package codec

import (
	"errors"
	"math"
	"testing"
)

func TestRoundTripAllTypes(t *testing.T) {
	w := Writer{}
	w.U8(0xAB)
	w.U16(0xBEEF)
	w.U32(0xDEADBEEF)
	w.U64(math.MaxUint64 - 5)
	w.I32(-7)
	w.I64(math.MinInt64)
	w.Bool(true)
	w.Bool(false)
	w.Bytes([]byte("hello"))
	w.Bytes(nil)
	w.Str("héllo")
	r := NewReader(w.Buf)
	if r.U8() != 0xAB || r.U16() != 0xBEEF || r.U32() != 0xDEADBEEF || r.U64() != math.MaxUint64-5 || r.I32() != -7 || r.I64() != math.MinInt64 {
		t.Fatal("integers")
	}
	if !r.Bool() || r.Bool() {
		t.Fatal("bools")
	}
	if string(r.Bytes()) != "hello" || len(r.Bytes()) != 0 || r.Str() != "héllo" {
		t.Fatal("byte strings")
	}
	if err := r.Done(); err != nil {
		t.Fatal(err)
	}
}

func TestBytesCopyVersusAlias(t *testing.T) {
	w := Writer{}
	w.Bytes([]byte("abc"))
	buf := w.Buf
	cp := NewReader(buf).Bytes()
	al := NewReader(buf).BytesNoCopy()
	buf[4] = 'X'
	if string(cp) != "abc" || string(al) != "Xbc" {
		t.Fatalf("copy=%q alias=%q", cp, al)
	}
}

func TestStickyErrors(t *testing.T) {
	r := NewReader([]byte{1, 2})
	if r.U32() != 0 || !errors.Is(r.Err(), ErrShort) {
		t.Fatal("short read")
	}
	if r.U8() != 0 || r.U16() != 0 || r.U64() != 0 || r.Str() != "" || r.Bytes() != nil || r.BytesNoCopy() != nil || r.Count(1) != 0 {
		t.Fatal("reads after an error must return zero values")
	}
	if !errors.Is(r.Done(), ErrShort) {
		t.Fatal("Done must report the first error")
	}
}

func TestLengthPrefixBeyondInputIsRejected(t *testing.T) {
	w := Writer{}
	w.U32(1 << 30)
	w.U8(1)
	for name, f := range map[string]func(*Reader){
		"Bytes":       func(r *Reader) { r.Bytes() },
		"BytesNoCopy": func(r *Reader) { r.BytesNoCopy() },
		"Str":         func(r *Reader) { r.Str() },
	} {
		r := NewReader(w.Buf)
		f(r)
		if !errors.Is(r.Err(), ErrTooLarge) {
			t.Errorf("%s: %v", name, r.Err())
		}
	}
}

func TestCountBoundsAllocation(t *testing.T) {
	w := Writer{}
	w.U32(1000)
	w.Buf = append(w.Buf, make([]byte, 100)...)
	r := NewReader(w.Buf)
	if n := r.Count(4); n != 0 || !errors.Is(r.Err(), ErrTooLarge) {
		t.Fatalf("a count that cannot fit in the input must be rejected, got %d %v", n, r.Err())
	}
	w = Writer{}
	w.U32(3)
	w.Buf = append(w.Buf, make([]byte, 12)...)
	r = NewReader(w.Buf)
	if n := r.Count(4); n != 3 || r.Err() != nil {
		t.Fatal(n, r.Err())
	}
	r = NewReader(w.Buf)
	if n := r.Count(0); n != 3 {
		t.Fatal("minElem below 1 is treated as 1")
	}
}

func TestDoneDetectsTrailingBytes(t *testing.T) {
	r := NewReader([]byte{1, 2, 3})
	r.U8()
	if r.Remaining() != 2 {
		t.Fatal(r.Remaining())
	}
	if r.Done() == nil {
		t.Fatal("trailing bytes not reported")
	}
}

func FuzzReader(f *testing.F) {
	f.Add([]byte{0, 0, 0, 3, 'a', 'b', 'c', 9})
	f.Fuzz(func(t *testing.T, b []byte) {
		r := NewReader(b)
		r.Count(4)
		r.Str()
		r.Bytes()
		r.U64()
		r.Done()
	})
}
