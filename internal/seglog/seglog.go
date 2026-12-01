// Package seglog implements the append-only segmented log that stores the
// committed records of one partition.
//
// A log is a directory of segments. Segment N is the pair of files
// <base>.log (concatenated record batches) and <base>.idx (a sparse index of
// 16-byte entries: relative offset, file position, running maximum batch
// timestamp). The index is advisory: it is rebuilt whenever it fails
// validation, and every read verifies the CRC of the batches it returns.
package seglog

import (
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"

	"streamforge/internal/record"
	"streamforge/internal/vfs"
)

// OnCorrupt selects what Open does when it finds a damaged batch.
type OnCorrupt int

const (
	// TruncateOnCorrupt cuts the log at the first damaged batch and discards
	// everything after it (the default). A replica recovers the lost suffix from
	// its leader.
	TruncateOnCorrupt OnCorrupt = iota
	// FailOnCorrupt makes Open return an error instead.
	FailOnCorrupt
)

// Config holds log tuning parameters.
type Config struct {
	SegmentBytes       int64 // roll when the active segment would exceed this
	IndexIntervalBytes int64 // bytes of log between sparse index entries
	RetentionBytes     int64 // delete oldest segments beyond this size; <=0 unlimited
	RetentionMs        int64 // delete segments older than this; <=0 unlimited
	DeleteRetentionMs  int64 // how long compaction keeps tombstones
	FastOpen           bool  // trust valid indexes of closed segments instead of scanning them
	OnCorrupt          OnCorrupt
}

// DefaultConfig returns conservative defaults.
func DefaultConfig() Config {
	return Config{SegmentBytes: 64 << 20, IndexIntervalBytes: 4096, DeleteRetentionMs: 24 * 3600 * 1000}
}

var (
	// ErrOffsetOutOfRange is wrapped by OffsetRangeError.
	ErrOffsetOutOfRange = errors.New("seglog: offset out of range")
	// ErrCorrupt reports a damaged batch found while reading.
	ErrCorrupt = errors.New("seglog: corrupt data")
	// ErrBroken means an earlier failed write could not be rolled back.
	ErrBroken = errors.New("seglog: log is broken after failed write")
	ErrClosed = errors.New("seglog: closed")
)

// OffsetRangeError carries the valid range.
type OffsetRangeError struct{ Requested, Start, End int64 }

func (e *OffsetRangeError) Error() string {
	return fmt.Sprintf("seglog: offset %d out of range [%d,%d]", e.Requested, e.Start, e.End)
}
func (e *OffsetRangeError) Unwrap() error { return ErrOffsetOutOfRange }

// ProducerState is the last accepted batch of an idempotent producer.
type ProducerState struct {
	LastSeq   int32 // sequence of the last record of the last batch
	FirstSeq  int32
	BaseOff   int64 // base offset of the last batch
	LastOff   int64
	RaftIndex uint64
}

// RecoveryReport describes what Open repaired.
type RecoveryReport struct {
	Segments       int
	TruncatedBytes int64
	DroppedSegs    int
	CorruptAt      string // description of the first damage found, empty if none
	IndexRebuilt   int
	CleanedTemp    int
}

type idxEntry struct {
	rel uint32
	pos uint32
	ts  int64
}

const idxEntrySize = 16

type segment struct {
	base      int64
	log, idx  vfs.File
	size      int64
	next      int64 // one past the last offset covered
	maxAppend int64
	entries   []idxEntry
	sinceIdx  int64
	lastPos   int64
	lastRel   uint32
	lastTS    int64
	lastRaft  uint64
	batches   int
	indexedTS int64
}

// Log is a segmented append-only log. It is safe for concurrent use.
type Log struct {
	mu        sync.RWMutex
	fs        vfs.FS
	dir       string
	cfg       Config
	segs      []*segment
	next      int64
	lastRaft  uint64
	broken    error
	closed    bool
	producers map[int64]ProducerState
}

func logName(dir string, base int64) string { return path.Join(dir, fmt.Sprintf("%020d.log", base)) }
func idxName(dir string, base int64) string { return path.Join(dir, fmt.Sprintf("%020d.idx", base)) }

// Open opens or creates the log in dir and repairs any damage left by a crash.
func Open(fsys vfs.FS, dir string, cfg Config) (*Log, RecoveryReport, error) {
	var rep RecoveryReport
	if cfg.SegmentBytes <= 0 {
		cfg.SegmentBytes = 64 << 20
	}
	if cfg.IndexIntervalBytes <= 0 {
		cfg.IndexIntervalBytes = 4096
	}
	if err := fsys.MkdirAll(dir); err != nil {
		return nil, rep, err
	}
	names, err := fsys.List(dir)
	if err != nil {
		return nil, rep, err
	}
	var bases []int64
	for _, n := range names {
		switch {
		case strings.HasSuffix(n, ".cleaned") || strings.HasSuffix(n, ".tmp"):
			if err := fsys.Remove(path.Join(dir, n)); err != nil {
				return nil, rep, err
			}
			rep.CleanedTemp++
		case strings.HasSuffix(n, ".log"):
			b, err := strconv.ParseInt(strings.TrimSuffix(n, ".log"), 10, 64)
			if err != nil {
				return nil, rep, fmt.Errorf("seglog: bad segment name %q", n)
			}
			bases = append(bases, b)
		}
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	l := &Log{fs: fsys, dir: dir, cfg: cfg, producers: map[int64]ProducerState{}}
	for i, b := range bases {
		last := i == len(bases)-1
		seg, bad, err := l.loadSegment(b, last, &rep)
		if err != nil {
			return nil, rep, err
		}
		if len(l.segs) > 0 && seg.base < l.segs[len(l.segs)-1].next {
			bad = fmt.Sprintf("segment %d overlaps previous segment", b)
			seg.log.Close()
			seg.idx.Close()
			if cfg.OnCorrupt == FailOnCorrupt {
				return nil, rep, fmt.Errorf("%w: %s", ErrCorrupt, bad)
			}
			rep.CorruptAt = firstNonEmpty(rep.CorruptAt, bad)
			rep.DroppedSegs += len(bases) - i
			if err := l.dropFiles(bases[i:]); err != nil {
				return nil, rep, err
			}
			break
		}
		l.segs = append(l.segs, seg)
		if bad != "" {
			rep.CorruptAt = firstNonEmpty(rep.CorruptAt, bad)
			if cfg.OnCorrupt == FailOnCorrupt {
				return nil, rep, fmt.Errorf("%w: %s", ErrCorrupt, bad)
			}
			if !last {
				rep.DroppedSegs += len(bases) - i - 1
				if err := l.dropFiles(bases[i+1:]); err != nil {
					return nil, rep, err
				}
			}
			break
		}
	}
	if len(l.segs) == 0 {
		if _, err := l.newSegment(0); err != nil {
			return nil, rep, err
		}
	}
	act := l.segs[len(l.segs)-1]
	l.next = act.next
	for _, s := range l.segs {
		if s.lastRaft > l.lastRaft {
			l.lastRaft = s.lastRaft
		}
	}
	rep.Segments = len(l.segs)
	if err := fsys.SyncDir(dir); err != nil {
		return nil, rep, err
	}
	return l, rep, nil
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func (l *Log) dropFiles(bases []int64) error {
	for _, b := range bases {
		for _, n := range []string{logName(l.dir, b), idxName(l.dir, b)} {
			if l.fs.Exists(n) {
				if err := l.fs.Remove(n); err != nil {
					return err
				}
			}
		}
	}
	return l.fs.SyncDir(l.dir)
}

func (l *Log) newSegment(base int64) (*segment, error) {
	lf, err := l.fs.Open(logName(l.dir, base), true)
	if err != nil {
		return nil, err
	}
	xf, err := l.fs.Open(idxName(l.dir, base), true)
	if err != nil {
		lf.Close()
		return nil, err
	}
	s := &segment{base: base, log: lf, idx: xf, next: base}
	l.segs = append(l.segs, s)
	return s, nil
}

// loadSegment scans or fast-loads one segment. A non-empty bad string means the
// segment was cut at the first damaged batch.
func (l *Log) loadSegment(base int64, last bool, rep *RecoveryReport) (*segment, string, error) {
	lf, err := l.fs.Open(logName(l.dir, base), false)
	if err != nil {
		return nil, "", err
	}
	xf, err := l.fs.Open(idxName(l.dir, base), true)
	if err != nil {
		lf.Close()
		return nil, "", err
	}
	s := &segment{base: base, log: lf, idx: xf, next: base}
	if l.cfg.FastOpen && !last && l.tryFastLoad(s) {
		l.noteProducersFromTail(s)
		return s, "", nil
	}
	// Full scan.
	s.entries = nil
	s.sinceIdx = 0
	bad := ""
	pos, err := scanFile(lf, func(p int64, raw []byte, h record.Header) error {
		if h.BaseOffset < s.next || h.BaseOffset < base {
			return fmt.Errorf("batch base offset %d regresses below %d", h.BaseOffset, s.next)
		}
		s.noteBatch(p, int64(len(raw)), h, l.cfg.IndexIntervalBytes)
		l.noteProducer(h)
		return nil
	}, &bad)
	if err != nil {
		return nil, "", err
	}
	if bad != "" {
		bad = fmt.Sprintf("segment %d at position %d: %s", base, pos, bad)
	}
	if pos < lf.Size() {
		rep.TruncatedBytes += lf.Size() - pos
		if err := lf.Truncate(pos); err != nil {
			return nil, "", err
		}
		if err := lf.Sync(); err != nil {
			return nil, "", err
		}
	}
	s.size = pos
	if err := l.rewriteIdx(s); err != nil {
		return nil, "", err
	}
	rep.IndexRebuilt++
	if bad != "" && last {
		// A bad tail in the last segment is the normal torn write.
		return s, "", nil
	}
	return s, bad, nil
}

func (l *Log) noteProducersFromTail(s *segment) {
	// FastOpen skips producer-state reconstruction for closed segments except the
	// last batch, which is enough to resume idempotent producers that were
	// active near the end of the segment.
	if s.batches == 0 {
		return
	}
	buf := make([]byte, record.HeaderSize)
	if _, err := s.log.ReadAt(buf, s.lastPos); err == nil {
		if h, err := record.ReadHeader(buf); err == nil {
			l.noteProducer(h)
		}
	}
}

func (l *Log) noteProducer(h record.Header) {
	if h.ProducerID == 0 || h.Count == 0 {
		return
	}
	l.producers[h.ProducerID] = ProducerState{
		FirstSeq: h.BaseSeq, LastSeq: h.BaseSeq + int32(h.Count) - 1,
		BaseOff: h.BaseOffset, LastOff: h.LastOffset(), RaftIndex: h.RaftIndex,
	}
}

func (s *segment) noteBatch(pos, n int64, h record.Header, interval int64) {
	if s.batches == 0 || s.sinceIdx >= interval {
		s.addEntry(pos, h)
		s.sinceIdx = 0
	}
	s.sinceIdx += n
	s.lastPos = pos
	s.lastRel = uint32(h.BaseOffset - s.base)
	if h.MaxTimestamp > s.lastTS {
		s.lastTS = h.MaxTimestamp
	}
	s.next = h.LastOffset() + 1
	if h.AppendTime > s.maxAppend {
		s.maxAppend = h.AppendTime
	}
	if h.RaftIndex > s.lastRaft {
		s.lastRaft = h.RaftIndex
	}
	s.batches++
	s.size = pos + n
}

func (s *segment) addEntry(pos int64, h record.Header) {
	if h.MaxTimestamp > s.indexedTS {
		s.indexedTS = h.MaxTimestamp
	}
	s.entries = append(s.entries, idxEntry{rel: uint32(h.BaseOffset - s.base), pos: uint32(pos), ts: s.indexedTS})
}

// scanFile walks the batches of f. fn receives each verified batch. It stops at
// the first short or damaged batch, recording the reason in *bad, and returns
// the end position of the last good batch.
func scanFile(f vfs.File, fn func(pos int64, raw []byte, h record.Header) error, bad *string) (int64, error) {
	size := f.Size()
	var pos int64
	hdr := make([]byte, record.HeaderSize)
	for pos < size {
		if size-pos < record.HeaderSize {
			*bad = "short header"
			return pos, nil
		}
		if _, err := f.ReadAt(hdr, pos); err != nil {
			return pos, err
		}
		h, err := record.ReadHeader(hdr)
		if err != nil {
			*bad = err.Error()
			return pos, nil
		}
		if pos+int64(h.Total()) > size {
			*bad = "short batch"
			return pos, nil
		}
		raw := make([]byte, h.Total())
		if _, err := f.ReadAt(raw, pos); err != nil {
			return pos, err
		}
		if _, err := record.Verify(raw); err != nil {
			*bad = err.Error()
			return pos, nil
		}
		if err := fn(pos, raw, h); err != nil {
			*bad = err.Error()
			return pos, nil
		}
		pos += int64(len(raw))
	}
	return pos, nil
}

func (l *Log) tryFastLoad(s *segment) bool {
	n := s.idx.Size()
	if n == 0 || n%idxEntrySize != 0 {
		return false
	}
	buf := make([]byte, n)
	if _, err := s.idx.ReadAt(buf, 0); err != nil {
		return false
	}
	var ents []idxEntry
	var prevRel uint32
	var prevPos uint32
	for i := 0; i < len(buf); i += idxEntrySize {
		e := idxEntry{
			rel: be32(buf[i:]), pos: be32(buf[i+4:]), ts: int64(be64(buf[i+8:])),
		}
		if i > 0 && (e.rel <= prevRel || e.pos <= prevPos) {
			return false
		}
		prevRel, prevPos = e.rel, e.pos
		ents = append(ents, e)
	}
	lastE := ents[len(ents)-1]
	hdr := make([]byte, record.HeaderSize)
	if _, err := s.log.ReadAt(hdr, int64(lastE.pos)); err != nil {
		return false
	}
	h, err := record.ReadHeader(hdr)
	if err != nil || int64(lastE.pos)+int64(h.Total()) != s.log.Size() || h.BaseOffset != s.base+int64(lastE.rel) {
		return false
	}
	raw := make([]byte, h.Total())
	if _, err := s.log.ReadAt(raw, int64(lastE.pos)); err != nil {
		return false
	}
	if _, err := record.Verify(raw); err != nil {
		return false
	}
	s.entries = ents
	s.size = s.log.Size()
	s.next = h.LastOffset() + 1
	s.lastPos = int64(lastE.pos)
	s.lastRel = lastE.rel
	s.lastTS = lastE.ts
	if h.MaxTimestamp > s.lastTS {
		s.lastTS = h.MaxTimestamp
	}
	s.maxAppend = h.AppendTime
	s.lastRaft = h.RaftIndex
	s.batches = 1
	return true
}

func be32(b []byte) uint32 {
	return uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])
}
func be64(b []byte) uint64 { return uint64(be32(b))<<32 | uint64(be32(b[4:])) }
func put32(b []byte, v uint32) {
	b[0], b[1], b[2], b[3] = byte(v>>24), byte(v>>16), byte(v>>8), byte(v)
}
func put64(b []byte, v uint64) { put32(b, uint32(v>>32)); put32(b[4:], uint32(v)) }

func encodeIdx(ents []idxEntry) []byte {
	out := make([]byte, len(ents)*idxEntrySize)
	for i, e := range ents {
		put32(out[i*16:], e.rel)
		put32(out[i*16+4:], e.pos)
		put64(out[i*16+8:], uint64(e.ts))
	}
	return out
}

// rewriteIdx persists the in-memory index of s, ensuring the last batch is
// indexed so that FastOpen can validate the segment end.
func (l *Log) rewriteIdx(s *segment) error {
	if s.batches > 0 && (len(s.entries) == 0 || s.entries[len(s.entries)-1].rel != s.lastRel) {
		s.entries = append(s.entries, idxEntry{rel: s.lastRel, pos: uint32(s.lastPos), ts: maxI64(s.lastTS, s.indexedTS)})
	}
	if err := s.idx.Truncate(0); err != nil {
		return err
	}
	if len(s.entries) > 0 {
		if _, err := s.idx.Append(encodeIdx(s.entries)); err != nil {
			return err
		}
	}
	return s.idx.Sync()
}

func maxI64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// StartOffset is the first offset still stored.
func (l *Log) StartOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segs[0].base
}

// EndOffset is the offset that the next appended record will receive.
func (l *Log) EndOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.next
}

// LastRaftIndex is the highest replication index recorded in any batch.
func (l *Log) LastRaftIndex() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.lastRaft
}

// Size returns the total bytes of all segment files.
func (l *Log) Size() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var n int64
	for _, s := range l.segs {
		n += s.size
	}
	return n
}

// SegmentCount returns the number of segments.
func (l *Log) SegmentCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.segs)
}

// Producer returns the idempotent-producer state for pid.
func (l *Log) Producer(pid int64) (ProducerState, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	p, ok := l.producers[pid]
	return p, ok
}

// Append assigns offsets to the verified client batch raw (an encoded batch whose
// offsets start at 0), stamps appendTime and raftIndex, and appends it. It
// returns the base offset and the last offset.
func (l *Log) Append(raw []byte, appendTime int64, raftIndex uint64) (base, last int64, err error) {
	h, err := record.Verify(raw)
	if err != nil {
		return 0, 0, err
	}
	if h.Total() != len(raw) {
		return 0, 0, fmt.Errorf("%w: trailing bytes after batch", record.ErrCorrupt)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.writableLocked(); err != nil {
		return 0, 0, err
	}
	buf := append([]byte(nil), raw...)
	record.Assign(buf, l.next, appendTime, raftIndex)
	h.BaseOffset = l.next
	h.AppendTime = appendTime
	h.RaftIndex = raftIndex
	if err := l.appendLocked(buf, h); err != nil {
		return 0, 0, err
	}
	return h.BaseOffset, h.LastOffset(), nil
}

// AppendRaw appends an already positioned batch (used when installing a leader
// snapshot). The base offset must not precede the current end of the log.
func (l *Log) AppendRaw(raw []byte) error {
	h, err := record.Verify(raw)
	if err != nil {
		return err
	}
	if h.Total() != len(raw) {
		return fmt.Errorf("%w: trailing bytes after batch", record.ErrCorrupt)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.writableLocked(); err != nil {
		return err
	}
	if h.BaseOffset < l.next {
		return fmt.Errorf("seglog: batch at %d precedes end offset %d", h.BaseOffset, l.next)
	}
	return l.appendLocked(raw, h)
}

func (l *Log) writableLocked() error {
	if l.closed {
		return ErrClosed
	}
	return l.broken
}

func (l *Log) appendLocked(buf []byte, h record.Header) error {
	act := l.segs[len(l.segs)-1]
	if act.size > 0 && act.size+int64(len(buf)) > l.cfg.SegmentBytes {
		if err := l.rollLocked(h.BaseOffset); err != nil {
			return err
		}
		act = l.segs[len(l.segs)-1]
	}
	if act.size == 0 && act.base != h.BaseOffset && act.batches == 0 {
		// Empty segment whose name no longer matches (offset jump after a
		// snapshot): rename by recreating it.
		if err := l.recreateEmptyLocked(act, h.BaseOffset); err != nil {
			return err
		}
		act = l.segs[len(l.segs)-1]
	}
	prev := act.size
	n, err := act.log.Append(buf)
	if err != nil || n != len(buf) {
		if err == nil {
			err = errors.New("short write")
		}
		if terr := act.log.Truncate(prev); terr != nil {
			l.broken = fmt.Errorf("%w: %v (rollback: %v)", ErrBroken, err, terr)
		}
		return err
	}
	act.noteBatch(prev, int64(len(buf)), h, l.cfg.IndexIntervalBytes)
	l.noteProducer(h)
	l.next = act.next
	if h.RaftIndex > l.lastRaft {
		l.lastRaft = h.RaftIndex
	}
	return nil
}

func (l *Log) recreateEmptyLocked(s *segment, base int64) error {
	s.log.Close()
	s.idx.Close()
	if err := l.dropFiles([]int64{s.base}); err != nil {
		return err
	}
	l.segs = l.segs[:len(l.segs)-1]
	_, err := l.newSegment(base)
	if err != nil {
		return err
	}
	return l.fs.SyncDir(l.dir)
}

func (l *Log) rollLocked(base int64) error {
	act := l.segs[len(l.segs)-1]
	if err := act.log.Sync(); err != nil {
		return err
	}
	if err := l.rewriteIdx(act); err != nil {
		return err
	}
	if _, err := l.newSegment(base); err != nil {
		return err
	}
	return l.fs.SyncDir(l.dir)
}

// Sync makes all appended data durable.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	act := l.segs[len(l.segs)-1]
	if err := act.log.Sync(); err != nil {
		return err
	}
	return nil
}

// Close syncs and closes the log.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	var first error
	for i, s := range l.segs {
		if i == len(l.segs)-1 && l.broken == nil {
			if err := s.log.Sync(); err != nil && first == nil {
				first = err
			}
			if err := l.rewriteIdx(s); err != nil && first == nil {
				first = err
			}
		}
		s.log.Close()
		s.idx.Close()
	}
	return first
}

// Read returns concatenated verified batches that cover offsets >= offset, with
// at most maxBytes of data (but always at least one batch when any exists).
// Empty placeholder batches are skipped. next is the offset the caller should
// request next.
func (l *Log) Read(offset int64, maxBytes int) (data []byte, next int64, err error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, 0, ErrClosed
	}
	start := l.segs[0].base
	if offset < start || offset > l.next {
		return nil, 0, &OffsetRangeError{offset, start, l.next}
	}
	next = offset
	if offset == l.next {
		return nil, next, nil
	}
	i := sort.Search(len(l.segs), func(i int) bool { return l.segs[i].base > offset }) - 1
	if i < 0 {
		i = 0
	}
	pos := l.segs[i].floorPos(offset)
	hdr := make([]byte, record.HeaderSize)
	for ; i < len(l.segs); i++ {
		s := l.segs[i]
		for pos < s.size {
			if _, err := s.log.ReadAt(hdr, pos); err != nil {
				return nil, next, fmt.Errorf("%w: %v", ErrCorrupt, err)
			}
			h, err := record.ReadHeader(hdr)
			if err != nil || pos+int64(h.Total()) > s.size {
				return nil, next, fmt.Errorf("%w: segment %d position %d", ErrCorrupt, s.base, pos)
			}
			if h.LastOffset() < offset {
				pos += int64(h.Total())
				continue
			}
			if len(data) > 0 && len(data)+h.Total() > maxBytes {
				return data, next, nil
			}
			raw := make([]byte, h.Total())
			if _, err := s.log.ReadAt(raw, pos); err != nil {
				return nil, next, fmt.Errorf("%w: %v", ErrCorrupt, err)
			}
			if _, err := record.Verify(raw); err != nil {
				return nil, next, fmt.Errorf("%w: segment %d position %d: %v", ErrCorrupt, s.base, pos, err)
			}
			if h.Count > 0 {
				data = append(data, raw...)
			}
			next = h.LastOffset() + 1
			pos += int64(h.Total())
			if len(data) >= maxBytes {
				return data, next, nil
			}
		}
		pos = 0
	}
	return data, next, nil
}

// floorPos returns the file position of the last index entry whose offset is
// <= offset, or 0.
func (s *segment) floorPos(offset int64) int64 {
	rel := offset - s.base
	if rel < 0 {
		return 0
	}
	j := sort.Search(len(s.entries), func(j int) bool { return int64(s.entries[j].rel) > rel }) - 1
	if j < 0 {
		return 0
	}
	return int64(s.entries[j].pos)
}

// OffsetForTime returns the base offset of the first batch whose maximum
// timestamp is >= ts, or EndOffset when none exists. Precision is one batch.
func (l *Log) OffsetForTime(ts int64) (int64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	hdr := make([]byte, record.HeaderSize)
	for _, s := range l.segs {
		if s.batches == 0 {
			continue
		}
		// Entries hold the running maximum timestamp at sparse index points. The
		// first batch that reaches ts lies after the last entry below ts, which
		// may be the final entry: batches after it are not indexed.
		j := sort.Search(len(s.entries), func(j int) bool { return s.entries[j].ts >= ts })
		pos := int64(0)
		if j > 0 {
			pos = int64(s.entries[j-1].pos)
		}
		for pos < s.size {
			if _, err := s.log.ReadAt(hdr, pos); err != nil {
				return 0, err
			}
			h, err := record.ReadHeader(hdr)
			if err != nil {
				return 0, fmt.Errorf("%w: %v", ErrCorrupt, err)
			}
			if h.MaxTimestamp >= ts && h.Count > 0 {
				return h.BaseOffset, nil
			}
			pos += int64(h.Total())
		}
	}
	return l.next, nil
}

// TruncateFrom removes every batch that covers an offset >= offset and returns
// the new end offset.
func (l *Log) TruncateFrom(offset int64) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.writableLocked(); err != nil {
		return 0, err
	}
	if offset >= l.next {
		return l.next, nil
	}
	if offset < l.segs[0].base {
		offset = l.segs[0].base
	}
	// Drop whole segments that start at or after offset (never the first).
	for len(l.segs) > 1 && l.segs[len(l.segs)-1].base >= offset {
		s := l.segs[len(l.segs)-1]
		s.log.Close()
		s.idx.Close()
		if err := l.dropFiles([]int64{s.base}); err != nil {
			return 0, err
		}
		l.segs = l.segs[:len(l.segs)-1]
	}
	act := l.segs[len(l.segs)-1]
	var bad string
	var cutPos int64 = -1
	hdr := make([]byte, record.HeaderSize)
	for pos := int64(0); pos < act.size; {
		if _, err := act.log.ReadAt(hdr, pos); err != nil {
			return 0, err
		}
		h, err := record.ReadHeader(hdr)
		if err != nil {
			bad = err.Error()
			break
		}
		if h.LastOffset() >= offset {
			cutPos = pos
			break
		}
		pos += int64(h.Total())
	}
	_ = bad
	if cutPos >= 0 {
		if err := act.log.Truncate(cutPos); err != nil {
			return 0, err
		}
		if err := act.log.Sync(); err != nil {
			return 0, err
		}
	}
	if err := l.reindexLocked(act); err != nil {
		return 0, err
	}
	l.next = act.next
	l.lastRaft = 0
	for _, s := range l.segs {
		if s.lastRaft > l.lastRaft {
			l.lastRaft = s.lastRaft
		}
	}
	return l.next, nil
}

// reindexLocked rescans a segment and rebuilds its in-memory and on-disk index.
func (l *Log) reindexLocked(s *segment) error {
	s.entries, s.sinceIdx, s.batches, s.next, s.maxAppend, s.lastRaft, s.lastTS, s.indexedTS = nil, 0, 0, s.base, 0, 0, 0, 0
	var bad string
	pos, err := scanFile(s.log, func(p int64, raw []byte, h record.Header) error {
		s.noteBatch(p, int64(len(raw)), h, l.cfg.IndexIntervalBytes)
		return nil
	}, &bad)
	if err != nil {
		return err
	}
	s.size = pos
	return l.rewriteIdx(s)
}

// Reset discards all data and restarts the log empty at startOffset.
func (l *Log) Reset(startOffset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	var bases []int64
	for _, s := range l.segs {
		s.log.Close()
		s.idx.Close()
		bases = append(bases, s.base)
	}
	if err := l.dropFiles(bases); err != nil {
		return err
	}
	l.segs = nil
	l.producers = map[int64]ProducerState{}
	l.broken = nil
	if _, err := l.newSegment(startOffset); err != nil {
		return err
	}
	l.next = startOffset
	l.lastRaft = 0
	return l.fs.SyncDir(l.dir)
}

// EnforceRetention deletes whole closed segments that exceed the size or age
// limits and returns how many were removed. The active segment is never removed.
func (l *Log) EnforceRetention(now int64) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	var total int64
	for _, s := range l.segs {
		total += s.size
	}
	removed := 0
	for len(l.segs) > 1 {
		s := l.segs[0]
		over := l.cfg.RetentionBytes > 0 && total > l.cfg.RetentionBytes
		old := l.cfg.RetentionMs > 0 && s.maxAppend > 0 && now-s.maxAppend > l.cfg.RetentionMs
		if !over && !old {
			break
		}
		s.log.Close()
		s.idx.Close()
		if err := l.dropFiles([]int64{s.base}); err != nil {
			return removed, err
		}
		total -= s.size
		l.segs = l.segs[1:]
		removed++
	}
	return removed, nil
}

// Problem is a damaged region found by Scrub.
type Problem struct {
	Segment  int64
	Position int64
	Reason   string
}

// Scrub verifies every batch of every segment.
func (l *Log) Scrub() ([]Problem, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var out []Problem
	for _, s := range l.segs {
		var bad string
		pos, err := scanFile(s.log, func(int64, []byte, record.Header) error { return nil }, &bad)
		if err != nil {
			return out, err
		}
		if bad != "" {
			out = append(out, Problem{Segment: s.base, Position: pos, Reason: bad})
		}
	}
	return out, nil
}
