package seglog

import (
	"fmt"

	"streamforge/internal/record"
	"streamforge/internal/vfs"
)

// CompactResult summarises one compaction pass.
type CompactResult struct {
	SegmentsRewritten int
	RecordsRemoved    int64
	BytesBefore       int64
	BytesAfter        int64
}

// Compact rewrites closed segments so that only the newest record of every key
// survives. Records without a key are always kept. Tombstones (nil values) are
// kept until DeleteRetentionMs after the batch append time, then removed. The
// active segment is never rewritten, but its records count when deciding which
// older records are superseded.
//
// Every rewritten segment is replaced with an atomic rename, so a crash leaves
// each segment either fully old or fully new. Offsets of surviving records never
// change; a batch that loses all of its records is replaced with an empty
// placeholder when it is the last batch of its segment or belongs to an
// idempotent producer, which preserves the offset span, the replication index
// and the producer sequence state.
func (l *Log) Compact(now int64) (CompactResult, error) {
	var res CompactResult
	l.mu.RLock()
	if l.closed {
		l.mu.RUnlock()
		return res, ErrClosed
	}
	if len(l.segs) < 2 {
		l.mu.RUnlock()
		return res, nil
	}
	latest := map[string]int64{}
	segs := append([]*segment(nil), l.segs...)
	for _, s := range segs {
		if err := forEachBatch(s, func(_ int64, raw []byte) error {
			b, _, err := record.Decode(raw)
			if err != nil {
				return err
			}
			for _, r := range b.Records {
				if r.Key != nil {
					latest[string(r.Key)] = r.Offset
				}
			}
			return nil
		}); err != nil {
			l.mu.RUnlock()
			return res, err
		}
	}
	l.mu.RUnlock()

	for _, s := range segs[:len(segs)-1] {
		if err := l.compactSegment(s, latest, now, &res); err != nil {
			return res, err
		}
	}
	return res, nil
}

func forEachBatch(s *segment, fn func(pos int64, raw []byte) error) error {
	var bad string
	_, err := scanFile(s.log, func(p int64, raw []byte, _ record.Header) error { return fn(p, raw) }, &bad)
	if err != nil {
		return err
	}
	if bad != "" {
		return fmt.Errorf("%w: segment %d: %s", ErrCorrupt, s.base, bad)
	}
	return nil
}

func (l *Log) compactSegment(s *segment, latest map[string]int64, now int64, res *CompactResult) error {
	var out []byte
	var removed int64
	changed := false
	type item struct {
		raw []byte
		h   record.Header
	}
	var items []item
	err := forEachBatch(s, func(_ int64, raw []byte) error {
		b, _, err := record.Decode(raw)
		if err != nil {
			return err
		}
		keep := b.Records[:0:0]
		for _, r := range b.Records {
			drop := false
			if r.Key != nil {
				if latest[string(r.Key)] != r.Offset {
					drop = true
				} else if r.Value == nil && l.cfg.DeleteRetentionMs > 0 && b.AppendTime > 0 && now-b.AppendTime > l.cfg.DeleteRetentionMs {
					drop = true
				}
			}
			if drop {
				removed++
			} else {
				keep = append(keep, r)
			}
		}
		if len(keep) == len(b.Records) {
			items = append(items, item{raw: raw, h: b.Header})
			return nil
		}
		changed = true
		nb := &record.Batch{Header: b.Header, Records: keep}
		if len(keep) > 0 {
			// LastOffsetDelta is relative to the (possibly new) base offset.
			nb.LastOffsetDelta = uint32(b.LastOffset() - keep[0].Offset)
		}
		enc, err := record.Encode(nb)
		if err != nil {
			return err
		}
		items = append(items, item{raw: enc, h: nb.Header})
		return nil
	})
	if err != nil {
		return err
	}
	if !changed {
		return nil
	}
	// Drop fully emptied batches except the ones that must stay.
	kept := items[:0]
	for i, it := range items {
		h, _ := record.ReadHeader(it.raw)
		if h.Count == 0 && i != len(items)-1 && h.ProducerID == 0 {
			continue
		}
		kept = append(kept, it)
	}
	for _, it := range kept {
		out = append(out, it.raw...)
	}
	tmp := logName(l.dir, s.base) + ".cleaned"
	if l.fs.Exists(tmp) {
		if err := l.fs.Remove(tmp); err != nil {
			return err
		}
	}
	f, err := l.fs.Open(tmp, true)
	if err != nil {
		return err
	}
	if _, err := f.Append(out); err != nil {
		f.Close()
		l.fs.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		l.fs.Remove(tmp)
		return err
	}
	f.Close()

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	present := false
	for _, x := range l.segs {
		if x == s {
			present = true
		}
	}
	if !present {
		l.fs.Remove(tmp)
		return nil
	}
	before := s.size
	s.log.Close()
	if err := l.fs.Rename(tmp, logName(l.dir, s.base)); err != nil {
		return err
	}
	if err := l.fs.SyncDir(l.dir); err != nil {
		return err
	}
	nf, err := l.fs.Open(logName(l.dir, s.base), false)
	if err != nil {
		return err
	}
	s.log = nf
	if err := l.reindexLocked(s); err != nil {
		return err
	}
	res.SegmentsRewritten++
	res.RecordsRemoved += removed
	res.BytesBefore += before
	res.BytesAfter += s.size
	return nil
}

var _ vfs.FS = vfs.OS{}
