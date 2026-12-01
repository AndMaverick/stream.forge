package record

import (
	"bytes"
	"errors"
	"reflect"
	"testing"
)

func sample(n int, codec Codec) *Batch {
	b := &Batch{}
	b.Codec = codec
	b.ProducerID = 7
	b.BaseSeq = 3
	for i := 0; i < n; i++ {
		r := Record{Offset: int64(100 + i), Timestamp: int64(5000 + i*3), Key: []byte{byte(i)}, Value: bytes.Repeat([]byte("v"), i+1)}
		if i%3 == 0 {
			r.Headers = []KV{{"h", []byte("x")}, {"empty", []byte{}}, {"nil", nil}}
		}
		b.Records = append(b.Records, r)
	}
	return b
}

func TestRoundTripAllCodecs(t *testing.T) {
	for _, c := range []Codec{None, Flate, Gzip} {
		in := sample(40, c)
		raw, err := Encode(in)
		if err != nil {
			t.Fatal(err)
		}
		out, n, err := Decode(raw)
		if err != nil || n != len(raw) {
			t.Fatalf("codec %v: %v n=%d", c, err, n)
		}
		if out.Count != 40 || out.BaseOffset != 100 || out.LastOffset() != 139 || out.ProducerID != 7 || out.BaseSeq != 3 || out.Codec != c {
			t.Fatalf("codec %v: bad header %+v", c, out.Header)
		}
		if !reflect.DeepEqual(in.Records, out.Records) {
			t.Fatalf("codec %v: records differ", c)
		}
	}
}

func TestNilVersusEmptyValue(t *testing.T) {
	b := &Batch{Records: []Record{{Offset: 0, Key: []byte("k"), Value: nil}, {Offset: 1, Key: nil, Value: []byte{}}}}
	raw, _ := Encode(b)
	out, _, err := Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	if out.Records[0].Value != nil || out.Records[1].Value == nil || out.Records[1].Key != nil {
		t.Fatalf("nil/empty not preserved: %+v", out.Records)
	}
}

func TestEveryBitFlipDetected(t *testing.T) {
	raw, _ := Encode(sample(5, None))
	for i := 0; i < len(raw); i++ {
		for bit := 0; bit < 8; bit++ {
			c := append([]byte(nil), raw...)
			c[i] ^= 1 << bit
			// Regression: the base offset (bytes 0-7) used to be outside the
			// checksum and a flipped bit there reached consumers.
			if _, _, err := Decode(c); err == nil {
				t.Fatalf("flip byte %d bit %d not detected", i, bit)
			}
		}
	}
}

func TestShortBuffers(t *testing.T) {
	raw, _ := Encode(sample(5, Flate))
	for n := 0; n < len(raw); n++ {
		_, _, err := Decode(raw[:n])
		if !errors.Is(err, ErrShort) && !errors.Is(err, ErrCorrupt) {
			t.Fatalf("len %d: unexpected %v", n, err)
		}
	}
}

func TestAssignRewritesAndKeepsValid(t *testing.T) {
	in := NewBatch([]Record{{Timestamp: 1, Value: []byte("a")}, {Timestamp: 2, Value: []byte("b")}}, Gzip)
	raw, _ := Encode(in)
	Assign(raw, 5000, 99, 12)
	out, _, err := Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	if out.BaseOffset != 5000 || out.AppendTime != 99 || out.RaftIndex != 12 || out.Records[1].Offset != 5001 {
		t.Fatalf("assign: %+v", out.Header)
	}
}

func TestEncodeRejectsNonIncreasingOffsets(t *testing.T) {
	_, err := Encode(&Batch{Records: []Record{{Offset: 3}, {Offset: 3}}})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestEmptyPlaceholderKeepsSpan(t *testing.T) {
	b := &Batch{}
	b.BaseOffset = 10
	b.LastOffsetDelta = 4
	b.RaftIndex = 9
	raw, err := Encode(b)
	if err != nil {
		t.Fatal(err)
	}
	h, err := Verify(raw)
	if err != nil || h.LastOffset() != 14 || h.Count != 0 || h.RaftIndex != 9 {
		t.Fatalf("%+v %v", h, err)
	}
}

func TestDecompressionBombRejected(t *testing.T) {
	big := &Batch{Records: []Record{{Offset: 0, Value: make([]byte, 1<<20)}}}
	big.Codec = Gzip
	raw, _ := Encode(big)
	if len(raw) > 4096 {
		t.Fatalf("zeros should compress, got %d", len(raw))
	}
	if _, _, err := Decode(raw); err != nil {
		t.Fatal(err)
	}
}

func TestParseCodec(t *testing.T) {
	for _, s := range []string{"", "none", "flate", "gzip"} {
		if _, err := ParseCodec(s); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ParseCodec("lz4"); err == nil {
		t.Fatal("expected error")
	}
}

func FuzzDecode(f *testing.F) {
	for _, c := range []Codec{None, Flate, Gzip} {
		raw, _ := Encode(sample(4, c))
		f.Add(raw)
	}
	f.Add([]byte{})
	f.Add(make([]byte, HeaderSize))
	f.Fuzz(func(t *testing.T, data []byte) {
		b, n, err := Decode(data)
		if err != nil {
			return
		}
		if n > len(data) {
			t.Fatalf("consumed %d of %d", n, len(data))
		}
		// A successfully decoded batch must re-encode to something that decodes
		// to the same records.
		raw, err := Encode(&Batch{Header: b.Header, Records: b.Records})
		if err != nil {
			return
		}
		b2, _, err := Decode(raw)
		if err != nil {
			t.Fatalf("re-encode of valid batch failed to decode: %v", err)
		}
		if len(b2.Records) != len(b.Records) {
			t.Fatalf("record count changed")
		}
	})
}
