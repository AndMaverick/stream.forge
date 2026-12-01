package seglog

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"streamforge/internal/record"
	"streamforge/internal/vfs"
)

func mkBatch(t testing.TB, n int, keyf func(i int) []byte, valSize int, ts int64) []byte {
	t.Helper()
	recs := make([]record.Record, n)
	for i := range recs {
		recs[i] = record.Record{Timestamp: ts + int64(i), Value: make([]byte, valSize)}
		if keyf != nil {
			recs[i].Key = keyf(i)
		}
	}
	raw, err := record.Encode(record.NewBatch(recs, record.None))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func open(t testing.TB, fs vfs.FS, cfg Config) (*Log, RecoveryReport) {
	t.Helper()
	l, rep, err := Open(fs, "log", cfg)
	if err != nil {
		t.Fatal(err)
	}
	return l, rep
}

func readAll(t testing.TB, l *Log) []record.Record {
	t.Helper()
	var out []record.Record
	off := l.StartOffset()
	for off < l.EndOffset() {
		data, next, err := l.Read(off, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		for len(data) > 0 {
			b, n, err := record.Decode(data)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range b.Records {
				if r.Offset >= off {
					out = append(out, r)
				}
			}
			data = data[n:]
		}
		if next == off {
			break
		}
		off = next
	}
	return out
}

func TestAppendReadAcrossSegments(t *testing.T) {
	fs := vfs.NewMem(1)
	cfg := DefaultConfig()
	cfg.SegmentBytes = 600
	cfg.IndexIntervalBytes = 100
	l, _ := open(t, fs, cfg)
	var want int64
	for i := 0; i < 50; i++ {
		base, last, err := l.Append(mkBatch(t, 3, nil, 20, int64(i)), 1000+int64(i), uint64(i+1))
		if err != nil || base != want || last != want+2 {
			t.Fatalf("i=%d base=%d last=%d err=%v", i, base, last, err)
		}
		want += 3
	}
	if l.SegmentCount() < 5 {
		t.Fatalf("expected rolling, got %d segments", l.SegmentCount())
	}
	recs := readAll(t, l)
	if len(recs) != 150 {
		t.Fatalf("got %d records", len(recs))
	}
	for i, r := range recs {
		if r.Offset != int64(i) {
			t.Fatalf("offset %d at %d", r.Offset, i)
		}
	}
	// Mid-offset read returns the batch that covers it.
	data, next, err := l.Read(100, 1)
	if err != nil || next != 102 {
		t.Fatalf("next=%d err=%v", next, err)
	}
	b, _, _ := record.Decode(data)
	if b.BaseOffset != 99 {
		t.Fatalf("base %d", b.BaseOffset)
	}
	if l.LastRaftIndex() != 50 {
		t.Fatalf("raft %d", l.LastRaftIndex())
	}
}

func TestReadOutOfRange(t *testing.T) {
	l, _ := open(t, vfs.NewMem(1), DefaultConfig())
	l.Append(mkBatch(t, 2, nil, 4, 0), 1, 1)
	var oe *OffsetRangeError
	if _, _, err := l.Read(3, 100); !errors.As(err, &oe) || !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("%v", err)
	}
	if _, _, err := l.Read(-1, 100); err == nil {
		t.Fatal("negative offset must fail")
	}
	d, n, err := l.Read(2, 100)
	if err != nil || len(d) != 0 || n != 2 {
		t.Fatalf("tail read: %v %d", err, n)
	}
}

func TestReopenPreservesData(t *testing.T) {
	fs := vfs.NewMem(2)
	cfg := DefaultConfig()
	cfg.SegmentBytes = 500
	l, _ := open(t, fs, cfg)
	for i := 0; i < 30; i++ {
		l.Append(mkBatch(t, 2, nil, 30, int64(i)), 5, uint64(i+1))
	}
	l.Close()
	for _, fast := range []bool{false, true} {
		cfg.FastOpen = fast
		l2, rep := open(t, fs, cfg)
		if l2.EndOffset() != 60 || l2.LastRaftIndex() != 30 || rep.TruncatedBytes != 0 || rep.CorruptAt != "" {
			t.Fatalf("fast=%v end=%d raft=%d rep=%+v", fast, l2.EndOffset(), l2.LastRaftIndex(), rep)
		}
		if got := readAll(t, l2); len(got) != 60 {
			t.Fatalf("fast=%v got %d", fast, len(got))
		}
		l2.Close()
	}
}

// After a crash the log must be a prefix of what was appended, must contain
// everything synced before the crash, and must accept further appends.
func TestCrashRecoveryPrefixProperty(t *testing.T) {
	for seed := int64(0); seed < 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		fs := vfs.NewMem(seed)
		fs.TornGarble = 0.5
		cfg := DefaultConfig()
		cfg.SegmentBytes = int64(300 + rng.Intn(600))
		l, _ := open(t, fs, cfg)
		appended, synced := 0, 0
		for i := 0; i < 5+rng.Intn(40); i++ {
			if _, _, err := l.Append(mkBatch(t, 1+rng.Intn(3), nil, rng.Intn(40), 0), 1, uint64(i+1)); err != nil {
				t.Fatal(err)
			}
			appended++
			if rng.Intn(4) == 0 {
				if err := l.Sync(); err != nil {
					t.Fatal(err)
				}
				synced = appended
			}
		}
		fs.Crash()
		l2, rep := open(t, fs, cfg)
		got := int(l2.LastRaftIndex())
		if got < synced || got > appended {
			t.Fatalf("seed %d: recovered %d batches, synced %d appended %d rep=%+v", seed, got, synced, appended, rep)
		}
		recs := readAll(t, l2)
		for i, r := range recs {
			if r.Offset != int64(i) {
				t.Fatalf("seed %d: hole at %d", seed, i)
			}
		}
		if _, _, err := l2.Append(mkBatch(t, 1, nil, 3, 0), 1, 999); err != nil {
			t.Fatalf("seed %d: append after recovery: %v", seed, err)
		}
		if p, _ := l2.Scrub(); len(p) != 0 {
			t.Fatalf("seed %d: scrub %v", seed, p)
		}
	}
}

func TestCorruptionInMiddleTruncatesAndReports(t *testing.T) {
	fs := vfs.NewMem(3)
	cfg := DefaultConfig()
	cfg.SegmentBytes = 400
	l, _ := open(t, fs, cfg)
	for i := 0; i < 40; i++ {
		l.Append(mkBatch(t, 2, nil, 30, 0), 1, uint64(i+1))
	}
	l.Close()
	names := fs.Paths("log/")
	var victim string
	for _, n := range names {
		if len(n) > 4 && n[len(n)-4:] == ".log" {
			victim = n
			if n > "log/00000000000000000020" {
				break
			}
		}
	}
	if err := fs.Corrupt(victim, 90); err != nil {
		t.Fatal(err)
	}
	l2, rep := open(t, fs, cfg)
	if rep.CorruptAt == "" || rep.DroppedSegs == 0 {
		t.Fatalf("expected corruption report, got %+v", rep)
	}
	end := l2.EndOffset()
	if end >= 80 {
		t.Fatalf("log should have been cut, end=%d", end)
	}
	if got := readAll(t, l2); int64(len(got)) != end-l2.StartOffset() {
		t.Fatalf("records %d vs span %d", len(got), end)
	}
	l2.Close()
	cfg.OnCorrupt = FailOnCorrupt
	fs2 := vfs.NewMem(4)
	cfg.SegmentBytes = 300
	l3, _ := open(t, fs2, cfg)
	for i := 0; i < 20; i++ {
		l3.Append(mkBatch(t, 2, nil, 30, 0), 1, uint64(i+1))
	}
	l3.Close()
	fs2.Corrupt("log/00000000000000000000.log", 80)
	if _, _, err := Open(fs2, "log", cfg); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("FailOnCorrupt: %v", err)
	}
}

func TestReadDetectsBitRotAfterOpen(t *testing.T) {
	fs := vfs.NewMem(5)
	l, _ := open(t, fs, DefaultConfig())
	l.Append(mkBatch(t, 4, nil, 10, 0), 1, 1)
	fs.Corrupt("log/00000000000000000000.log", record.HeaderSize+2)
	if _, _, err := l.Read(0, 1000); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("%v", err)
	}
	if p, _ := l.Scrub(); len(p) != 1 {
		t.Fatalf("scrub %v", p)
	}
}

func TestRetentionBySizeAndAge(t *testing.T) {
	fs := vfs.NewMem(1)
	cfg := DefaultConfig()
	cfg.SegmentBytes = 400
	cfg.RetentionBytes = 1500
	l, _ := open(t, fs, cfg)
	for i := 0; i < 60; i++ {
		l.Append(mkBatch(t, 2, nil, 30, 0), 100, uint64(i+1))
	}
	n, err := l.EnforceRetention(200)
	if err != nil || n == 0 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if l.Size() > 1500+cfg.SegmentBytes {
		t.Fatalf("size %d", l.Size())
	}
	if l.StartOffset() == 0 {
		t.Fatal("start offset must advance")
	}
	var oe *OffsetRangeError
	if _, _, err := l.Read(0, 10); !errors.As(err, &oe) {
		t.Fatalf("%v", err)
	}
	cfg2 := DefaultConfig()
	cfg2.SegmentBytes = 400
	cfg2.RetentionMs = 50
	l2, _ := Open2(t, vfs.NewMem(2), cfg2)
	for i := 0; i < 30; i++ {
		l2.Append(mkBatch(t, 2, nil, 30, 0), int64(i), uint64(i+1))
	}
	n, _ = l2.EnforceRetention(100)
	if n == 0 || l2.SegmentCount() < 1 {
		t.Fatalf("age retention removed %d", n)
	}
	if got := readAll(t, l2); len(got) == 0 {
		t.Fatal("active segment must survive")
	}
}

func Open2(t testing.TB, fs vfs.FS, cfg Config) (*Log, RecoveryReport) { return open(t, fs, cfg) }

func TestCompactionKeepsLatestPerKey(t *testing.T) {
	fs := vfs.NewMem(1)
	cfg := DefaultConfig()
	cfg.SegmentBytes = 500
	cfg.DeleteRetentionMs = 1000
	l, _ := open(t, fs, cfg)
	latest := map[string]int64{}
	rng := rand.New(rand.NewSource(9))
	for i := 0; i < 120; i++ {
		k := fmt.Sprintf("k%d", rng.Intn(8))
		var val []byte = []byte(fmt.Sprintf("v%d", i))
		if rng.Intn(10) == 0 {
			val = nil
		}
		recs := []record.Record{{Key: []byte(k), Value: val, Timestamp: int64(i)}}
		raw, _ := record.Encode(record.NewBatch(recs, record.None))
		base, _, err := l.Append(raw, 100, uint64(i+1))
		if err != nil {
			t.Fatal(err)
		}
		latest[k] = base
	}
	end := l.EndOffset()
	before := l.Size()
	res, err := l.Compact(150)
	if err != nil {
		t.Fatal(err)
	}
	if res.SegmentsRewritten == 0 || res.RecordsRemoved == 0 || l.Size() >= before {
		t.Fatalf("compaction did nothing: %+v", res)
	}
	if l.EndOffset() != end || l.LastRaftIndex() != 120 {
		t.Fatalf("end %d raft %d", l.EndOffset(), l.LastRaftIndex())
	}
	seen := map[string]int64{}
	for _, r := range readAll(t, l) {
		if prev, ok := seen[string(r.Key)]; ok && prev > r.Offset {
			t.Fatal("offsets not increasing")
		}
		seen[string(r.Key)] = r.Offset
	}
	for k, off := range latest {
		if seen[k] != off {
			t.Fatalf("key %s: latest %d, surviving %d", k, off, seen[k])
		}
	}
	// A second pass is idempotent.
	res2, _ := l.Compact(150)
	if res2.RecordsRemoved != 0 {
		t.Fatalf("second pass removed %d", res2.RecordsRemoved)
	}
	// Reopen: offsets and next offset survive.
	l.Close()
	l2, rep := open(t, fs, cfg)
	if l2.EndOffset() != end || rep.CorruptAt != "" {
		t.Fatalf("reopen end=%d rep=%+v", l2.EndOffset(), rep)
	}
	// Tombstones older than DeleteRetentionMs are dropped.
	res3, _ := l2.Compact(1_000_000)
	_ = res3
	for _, r := range readAll(t, l2) {
		if r.Value == nil && r.Offset < l2.EndOffset()-60 {
			// closed-segment tombstones past retention must be gone
			if r.Offset < l2.segs[len(l2.segs)-1].base {
				t.Fatalf("tombstone at %d survived", r.Offset)
			}
		}
	}
	if l2.EndOffset() != end {
		t.Fatal("end offset changed")
	}
}

func TestCompactionCrashLeavesConsistentLog(t *testing.T) {
	for seed := int64(0); seed < 60; seed++ {
		fs := vfs.NewMem(seed)
		cfg := DefaultConfig()
		cfg.SegmentBytes = 300
		l, _ := open(t, fs, cfg)
		for i := 0; i < 60; i++ {
			recs := []record.Record{{Key: []byte{byte(i % 5)}, Value: []byte{byte(i)}}}
			raw, _ := record.Encode(record.NewBatch(recs, record.None))
			l.Append(raw, 1, uint64(i+1))
		}
		l.Sync()
		count := 0
		dead := false
		fs.Hook = func(op, name string) error {
			if dead {
				return vfs.ErrCrashed
			}
			if op == "rename" || op == "sync" {
				count++
				if count == int(seed)%7+1 {
					dead = true
					return vfs.ErrCrashed
				}
			}
			return nil
		}
		l.Compact(2)
		fs.Hook = nil
		fs.Crash()
		l2, _ := open(t, fs, cfg)
		recs := readAll(t, l2)
		last := map[byte]byte{}
		for _, r := range recs {
			last[r.Key[0]] = r.Value[0]
		}
		for k := byte(0); k < 5; k++ {
			if int(last[k])%5 != int(k) || last[k] < 55 {
				t.Fatalf("seed %d key %d lost its latest value: %v", seed, k, last[k])
			}
		}
		if l2.EndOffset() != 60 {
			t.Fatalf("seed %d: end %d", seed, l2.EndOffset())
		}
	}
}

func TestDiskFullRollsBackPartialWrite(t *testing.T) {
	fs := vfs.NewMem(1)
	l, _ := open(t, fs, DefaultConfig())
	l.Append(mkBatch(t, 2, nil, 50, 0), 1, 1)
	fs.SetLimit(fs.Used() + 40)
	if _, _, err := l.Append(mkBatch(t, 2, nil, 50, 0), 1, 2); !errors.Is(err, vfs.ErrNoSpace) {
		t.Fatalf("%v", err)
	}
	if l.EndOffset() != 2 {
		t.Fatalf("end %d", l.EndOffset())
	}
	fs.SetLimit(-1)
	base, _, err := l.Append(mkBatch(t, 2, nil, 50, 0), 1, 2)
	if err != nil || base != 2 {
		t.Fatalf("%d %v", base, err)
	}
	if p, _ := l.Scrub(); len(p) != 0 {
		t.Fatal(p)
	}
}

func TestOffsetForTimeAndTruncateAndReset(t *testing.T) {
	fs := vfs.NewMem(1)
	cfg := DefaultConfig()
	cfg.SegmentBytes = 300
	cfg.IndexIntervalBytes = 1
	l, _ := open(t, fs, cfg)
	for i := 0; i < 30; i++ {
		l.Append(mkBatch(t, 2, nil, 10, int64(i*100)), 1, uint64(i+1))
	}
	off, err := l.OffsetForTime(1500)
	if err != nil || off != 30 {
		t.Fatalf("off=%d err=%v", off, err)
	}
	if off, _ := l.OffsetForTime(1e9); off != l.EndOffset() {
		t.Fatalf("future time: %d", off)
	}
	end, err := l.TruncateFrom(21)
	if err != nil || end != 20 {
		t.Fatalf("truncate: %d %v", end, err)
	}
	if got := readAll(t, l); len(got) != 20 {
		t.Fatalf("%d", len(got))
	}
	base, _, err := l.Append(mkBatch(t, 1, nil, 5, 0), 1, 77)
	if err != nil || base != 20 {
		t.Fatalf("append after truncate %d %v", base, err)
	}
	if err := l.Reset(500); err != nil {
		t.Fatal(err)
	}
	if l.StartOffset() != 500 || l.EndOffset() != 500 {
		t.Fatal("reset")
	}
	if base, _, _ := l.Append(mkBatch(t, 1, nil, 5, 0), 1, 78); base != 500 {
		t.Fatalf("base %d", base)
	}
	l.Close()
	l2, _ := open(t, fs, cfg)
	if l2.StartOffset() != 500 || l2.EndOffset() != 501 {
		t.Fatalf("reopen after reset: %d %d", l2.StartOffset(), l2.EndOffset())
	}
}

func TestAppendRawSnapshotInstallJump(t *testing.T) {
	fs := vfs.NewMem(1)
	l, _ := open(t, fs, DefaultConfig())
	b := record.NewBatch([]record.Record{{Value: []byte("x")}}, record.None)
	b.Records[0].Offset = 40
	raw, _ := record.Encode(b)
	if err := l.Reset(40); err != nil {
		t.Fatal(err)
	}
	if err := l.AppendRaw(raw); err != nil {
		t.Fatal(err)
	}
	if err := l.AppendRaw(raw); err == nil {
		t.Fatal("regressing base offset must be rejected")
	}
	if l.EndOffset() != 41 {
		t.Fatal(l.EndOffset())
	}
}

func TestProducerStateSurvivesRestart(t *testing.T) {
	fs := vfs.NewMem(1)
	l, _ := open(t, fs, DefaultConfig())
	b := record.NewBatch([]record.Record{{Value: []byte("a")}, {Value: []byte("b")}}, record.None)
	b.ProducerID, b.BaseSeq = 42, 10
	raw, _ := record.Encode(b)
	l.Append(raw, 1, 1)
	l.Close()
	l2, _ := open(t, fs, DefaultConfig())
	st, ok := l2.Producer(42)
	if !ok || st.LastSeq != 11 || st.FirstSeq != 10 || st.BaseOff != 0 {
		t.Fatalf("%+v %v", st, ok)
	}
}

func TestModelBasedRandomOps(t *testing.T) {
	for seed := int64(0); seed < 40; seed++ {
		rng := rand.New(rand.NewSource(seed))
		fs := vfs.NewMem(seed)
		cfg := DefaultConfig()
		cfg.SegmentBytes = int64(250 + rng.Intn(500))
		cfg.FastOpen = rng.Intn(2) == 0
		l, _ := open(t, fs, cfg)
		var model []string // value per offset
		for step := 0; step < 120; step++ {
			switch rng.Intn(10) {
			case 0:
				l.Close()
				l, _ = open(t, fs, cfg)
			case 1:
				l.Sync()
				fs.Crash()
				l, _ = open(t, fs, cfg)
			default:
				n := 1 + rng.Intn(4)
				recs := make([]record.Record, n)
				for i := range recs {
					v := fmt.Sprintf("s%d-%d-%d", seed, step, i)
					recs[i] = record.Record{Value: []byte(v)}
				}
				raw, _ := record.Encode(record.NewBatch(recs, record.Codec(rng.Intn(3))))
				base, _, err := l.Append(raw, 1, uint64(len(model)+1))
				if err != nil {
					t.Fatal(err)
				}
				if int(base) != len(model) {
					t.Fatalf("seed %d: base %d model %d", seed, base, len(model))
				}
				for _, r := range recs {
					model = append(model, string(r.Value))
				}
				l.Sync() // keep the model exact across the crash branch
			}
			got := readAll(t, l)
			if len(got) != len(model) {
				t.Fatalf("seed %d step %d: %d vs %d", seed, step, len(got), len(model))
			}
			for i, r := range got {
				if string(r.Value) != model[i] {
					t.Fatalf("seed %d: mismatch at %d", seed, i)
				}
			}
		}
		l.Close()
	}
}

func FuzzOpenArbitrarySegment(f *testing.F) {
	good := mkBatch(f, 3, nil, 8, 0)
	f.Add(good)
	f.Add(append(append([]byte(nil), good...), good[:20]...))
	f.Fuzz(func(t *testing.T, data []byte) {
		fs := vfs.NewMem(1)
		fs.MkdirAll("log")
		file, _ := fs.Open("log/00000000000000000000.log", true)
		file.Append(data)
		fs.SyncDir("log")
		l, _, err := Open(fs, "log", DefaultConfig())
		if err != nil {
			t.Fatalf("Open must repair, not fail: %v", err)
		}
		if p, _ := l.Scrub(); len(p) != 0 {
			t.Fatalf("scrub after open: %v", p)
		}
		if _, _, err := l.Append(mkBatch(t, 1, nil, 2, 0), 1, 1); err != nil {
			t.Fatal(err)
		}
	})
}

// Regression: batches written after the last sparse index entry of a segment
// were invisible to OffsetForTime, which then answered "end of log".
func TestOffsetForTimeFindsBatchesAfterLastIndexEntry(t *testing.T) {
	fs := vfs.NewMem(5)
	cfg := DefaultConfig()
	cfg.IndexIntervalBytes = 1 << 20 // one index entry for the whole segment
	l, _ := open(t, fs, cfg)
	for i := 0; i < 6; i++ {
		if _, _, err := l.Append(mkBatch(t, 1, nil, 10, int64(1000*(i+1))), 1, uint64(i+1)); err != nil {
			t.Fatal(err)
		}
	}
	for ts, want := range map[int64]int64{500: 0, 1000: 0, 1001: 1, 3500: 3, 6000: 5, 6001: 6} {
		if got, err := l.OffsetForTime(ts); err != nil || got != want {
			t.Fatalf("OffsetForTime(%d) = %d, %v; want %d", ts, got, err, want)
		}
	}
	// And after a reopen, when the index is rebuilt from disk.
	l.Close()
	l, _ = open(t, fs, cfg)
	if got, _ := l.OffsetForTime(3500); got != 3 {
		t.Fatalf("after reopen OffsetForTime(3500) = %d, want 3", got)
	}
}
