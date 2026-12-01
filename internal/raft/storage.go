package raft

import (
	"errors"
	"fmt"
	"hash/crc32"
	"path"

	"streamforge/internal/codec"
	"streamforge/internal/vfs"
)

// HardState is the persistent election state.
type HardState struct {
	Term uint64
	Vote ID
}

// Storage is the write-ahead log of one Raft group.
//
// Record framing: len(u32) crc32c(u32) type(u8) body. The CRC covers type and
// body. A torn tail is detected by length or checksum and cut on open.
// Entry removal is logged as a truncate record; compaction rewrites the file
// atomically (write, sync, rename, sync directory).
type Storage struct {
	fs      vfs.FS
	dir     string
	f       vfs.File
	hs      HardState
	snap    SnapshotMeta
	entries []Entry // entries[i].Index == snap.Index+1+i
	dirty   bool
	bytes   int64 // approximate payload bytes held in entries
}

const (
	recHardState = 1
	recEntry     = 2
	recTruncate  = 3
	recSnapshot  = 4
	walName      = "raft.wal"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// OpenStorage opens (creating if needed) the log in dir. initial is the
// membership recorded in a brand new log; it is ignored when a log exists.
func OpenStorage(fsys vfs.FS, dir string, initial Membership) (*Storage, error) {
	if err := fsys.MkdirAll(dir); err != nil {
		return nil, err
	}
	name := path.Join(dir, walName)
	if fsys.Exists(name + ".new") {
		fsys.Remove(name + ".new")
	}
	s := &Storage{fs: fsys, dir: dir}
	fresh := !fsys.Exists(name)
	f, err := fsys.Open(name, true)
	if err != nil {
		return nil, err
	}
	s.f = f
	if fresh {
		s.snap.Members = Membership{Voters: append([]ID(nil), initial.Voters...), Learners: append([]ID(nil), initial.Learners...)}
		if err := s.writeSnapshotRec(); err != nil {
			return nil, err
		}
		if err := f.Sync(); err != nil {
			return nil, err
		}
		if err := fsys.SyncDir(dir); err != nil {
			return nil, err
		}
		return s, nil
	}
	data, err := vfs.ReadAll(f)
	if err != nil {
		return nil, err
	}
	good, err := s.replay(data)
	if err != nil {
		return nil, err
	}
	if int64(good) < f.Size() {
		if err := f.Truncate(int64(good)); err != nil {
			return nil, err
		}
		if err := f.Sync(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func frame(typ byte, body []byte) []byte {
	buf := make([]byte, 9+len(body))
	buf[8] = typ
	copy(buf[9:], body)
	n := uint32(len(body) + 1)
	buf[0], buf[1], buf[2], buf[3] = byte(n>>24), byte(n>>16), byte(n>>8), byte(n)
	c := crc32.Checksum(buf[8:], crcTable)
	buf[4], buf[5], buf[6], buf[7] = byte(c>>24), byte(c>>16), byte(c>>8), byte(c)
	return buf
}

// replay applies the records in data and returns the length of the valid prefix.
func (s *Storage) replay(data []byte) (int, error) {
	pos := 0
	for pos+9 <= len(data) {
		n := int(uint32(data[pos])<<24 | uint32(data[pos+1])<<16 | uint32(data[pos+2])<<8 | uint32(data[pos+3]))
		if n < 1 || pos+8+n > len(data) {
			break
		}
		crc := uint32(data[pos+4])<<24 | uint32(data[pos+5])<<16 | uint32(data[pos+6])<<8 | uint32(data[pos+7])
		body := data[pos+8 : pos+8+n]
		if crc32.Checksum(body, crcTable) != crc {
			break
		}
		if err := s.applyRecord(body[0], body[1:]); err != nil {
			// A checksummed record that does not parse is a software bug or
			// targeted damage; refuse to continue silently.
			return 0, fmt.Errorf("raft wal: record at %d: %w", pos, err)
		}
		pos += 8 + n
	}
	return pos, nil
}

func (s *Storage) applyRecord(typ byte, body []byte) error {
	r := codec.NewReader(body)
	switch typ {
	case recHardState:
		s.hs = HardState{Term: r.U64(), Vote: r.I32()}
	case recEntry:
		e := Entry{Index: r.U64(), Term: r.U64(), Type: EntryType(r.U8()), Data: r.Bytes()}
		if r.Err() == nil && e.Index != s.lastIndex()+1 {
			return fmt.Errorf("entry index %d does not follow %d", e.Index, s.lastIndex())
		}
		s.entries = append(s.entries, e)
		s.bytes += int64(len(e.Data))
	case recTruncate:
		from := r.U64()
		if r.Err() == nil {
			s.truncateMem(from)
		}
	case recSnapshot:
		s.snap = SnapshotMeta{Index: r.U64(), Term: r.U64(), Members: readMembership(r)}
		s.entries = nil
		s.bytes = 0
	default:
		return fmt.Errorf("unknown record type %d", typ)
	}
	return r.Done()
}

func (s *Storage) truncateMem(from uint64) {
	if from <= s.snap.Index {
		from = s.snap.Index + 1
	}
	keep := int(from - s.snap.Index - 1)
	if keep < len(s.entries) {
		for _, e := range s.entries[keep:] {
			s.bytes -= int64(len(e.Data))
		}
		s.entries = s.entries[:keep]
	}
}

func (s *Storage) write(typ byte, body []byte) error {
	_, err := s.f.Append(frame(typ, body))
	if err != nil {
		return err
	}
	s.dirty = true
	return nil
}

func (s *Storage) writeSnapshotRec() error {
	w := codec.Writer{}
	w.U64(s.snap.Index)
	w.U64(s.snap.Term)
	s.snap.Members.write(&w)
	return s.write(recSnapshot, w.Buf)
}

// SetHardState records the term and vote.
func (s *Storage) SetHardState(hs HardState) error {
	if hs == s.hs {
		return nil
	}
	w := codec.Writer{}
	w.U64(hs.Term)
	w.I32(hs.Vote)
	if err := s.write(recHardState, w.Buf); err != nil {
		return err
	}
	s.hs = hs
	return nil
}

// Append adds entries, first removing any existing entries from
// entries[0].Index on. Entries must be contiguous and not precede the snapshot.
func (s *Storage) Append(es []Entry) error {
	if len(es) == 0 {
		return nil
	}
	if es[0].Index <= s.snap.Index || es[0].Index > s.lastIndex()+1 {
		return fmt.Errorf("raft wal: append at %d outside (%d,%d]", es[0].Index, s.snap.Index, s.lastIndex()+1)
	}
	if es[0].Index <= s.lastIndex() {
		w := codec.Writer{}
		w.U64(es[0].Index)
		if err := s.write(recTruncate, w.Buf); err != nil {
			return err
		}
		s.truncateMem(es[0].Index)
	}
	for i, e := range es {
		if i > 0 && e.Index != es[i-1].Index+1 {
			return errors.New("raft wal: non-contiguous append")
		}
		w := codec.Writer{}
		w.U64(e.Index)
		w.U64(e.Term)
		w.U8(uint8(e.Type))
		w.Bytes(e.Data)
		if err := s.write(recEntry, w.Buf); err != nil {
			return err
		}
		s.entries = append(s.entries, e)
		s.bytes += int64(len(e.Data))
	}
	return nil
}

// Sync flushes pending writes to stable storage.
func (s *Storage) Sync() error {
	if !s.dirty {
		return nil
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	s.dirty = false
	return nil
}

// Dirty reports whether there are unsynced writes.
func (s *Storage) Dirty() bool { return s.dirty }

func (s *Storage) HardState() HardState   { return s.hs }
func (s *Storage) Snapshot() SnapshotMeta { return s.snap }
func (s *Storage) FirstIndex() uint64     { return s.snap.Index + 1 }
func (s *Storage) Bytes() int64           { return s.bytes }

func (s *Storage) lastIndex() uint64 { return s.snap.Index + uint64(len(s.entries)) }

// LastIndex is the index of the last entry (the snapshot index when empty).
func (s *Storage) LastIndex() uint64 { return s.lastIndex() }

// Term returns the term of index i. i may be the snapshot index.
func (s *Storage) Term(i uint64) (uint64, error) {
	if i == s.snap.Index {
		return s.snap.Term, nil
	}
	if i < s.snap.Index {
		return 0, ErrCompacted
	}
	if i > s.lastIndex() {
		return 0, fmt.Errorf("raft wal: index %d beyond last %d", i, s.lastIndex())
	}
	return s.entries[i-s.snap.Index-1].Term, nil
}

// Slice returns entries in [lo, hi) limited to roughly maxBytes (at least one).
func (s *Storage) Slice(lo, hi uint64, maxBytes int) ([]Entry, error) {
	if lo <= s.snap.Index {
		return nil, ErrCompacted
	}
	if hi > s.lastIndex()+1 {
		hi = s.lastIndex() + 1
	}
	if lo >= hi {
		return nil, nil
	}
	var out []Entry
	size := 0
	for i := lo; i < hi; i++ {
		e := s.entries[i-s.snap.Index-1]
		size += len(e.Data) + 24
		if len(out) > 0 && size > maxBytes {
			break
		}
		out = append(out, e)
	}
	return out, nil
}

// Compact discards entries up to and including index and records the snapshot
// point with the supplied membership. It rewrites the file atomically.
func (s *Storage) Compact(index uint64, members Membership) error {
	if index <= s.snap.Index {
		return nil
	}
	term, err := s.Term(index)
	if err != nil {
		return err
	}
	keep := append([]Entry(nil), s.entries[index-s.snap.Index:]...)
	meta := SnapshotMeta{Index: index, Term: term, Members: members}
	return s.rewrite(meta, keep)
}

// InstallSnapshot replaces the log with a snapshot received from the leader.
// Entries after the snapshot index are kept when the entry at that index has the
// same term, as Raft requires.
func (s *Storage) InstallSnapshot(meta SnapshotMeta) error {
	var keep []Entry
	if t, err := s.Term(meta.Index); err == nil && t == meta.Term && meta.Index >= s.snap.Index {
		if meta.Index < s.lastIndex() {
			keep = append(keep, s.entries[meta.Index-s.snap.Index:]...)
		}
	}
	return s.rewrite(meta, keep)
}

func (s *Storage) rewrite(meta SnapshotMeta, keep []Entry) error {
	name := path.Join(s.dir, walName)
	tmp := name + ".new"
	if s.fs.Exists(tmp) {
		if err := s.fs.Remove(tmp); err != nil {
			return err
		}
	}
	nf, err := s.fs.Open(tmp, true)
	if err != nil {
		return err
	}
	ns := &Storage{fs: s.fs, dir: s.dir, f: nf, snap: meta}
	if err := ns.writeSnapshotRec(); err != nil {
		nf.Close()
		s.fs.Remove(tmp)
		return err
	}
	hsw := codec.Writer{}
	hsw.U64(s.hs.Term)
	hsw.I32(s.hs.Vote)
	if err := ns.write(recHardState, hsw.Buf); err != nil {
		nf.Close()
		s.fs.Remove(tmp)
		return err
	}
	ns.hs = s.hs
	if err := ns.Append(keep); err != nil {
		nf.Close()
		s.fs.Remove(tmp)
		return err
	}
	if err := nf.Sync(); err != nil {
		nf.Close()
		s.fs.Remove(tmp)
		return err
	}
	if err := s.fs.Rename(tmp, name); err != nil {
		nf.Close()
		return err
	}
	if err := s.fs.SyncDir(s.dir); err != nil {
		return err
	}
	s.f.Close()
	s.f, s.snap, s.entries, s.bytes, s.dirty = nf, meta, ns.entries, ns.bytes, false
	return nil
}

// Close closes the file handle.
func (s *Storage) Close() error { return s.f.Close() }
