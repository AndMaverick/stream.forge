package vfs

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"path"
	"strings"
	"sync"
)

// Mem is an in-memory filesystem with an explicit durability model.
//
// File content becomes durable only on File.Sync. Directory entries (creation,
// rename, removal) become durable only on SyncDir of the containing directory.
// Crash discards everything that is not durable, optionally keeping a random
// prefix of the unsynced tail of append-only files (a torn write), and
// invalidates every open handle.
type Mem struct {
	mu    sync.Mutex
	ns    map[string]*inode // live namespace
	dns   map[string]*inode // durable namespace
	dirs  map[string]struct{}
	epoch int
	rng   *rand.Rand

	limit int64 // total byte limit, <0 means unlimited
	// Hook, if set, is consulted before each operation. Operation names are
	// "open", "append", "sync", "truncate", "rename", "remove", "syncdir".
	// A non-nil error is returned to the caller and the operation is skipped.
	Hook func(op, name string) error
	// TornGarble is the probability that the torn tail kept by a crash has its
	// last bytes overwritten with noise.
	TornGarble float64
	// Syncs counts successful file syncs (useful for group-commit assertions).
	Syncs int
}

type inode struct {
	data    []byte
	durable []byte
}

// NewMem returns an empty filesystem. seed drives torn-write randomness.
func NewMem(seed int64) *Mem {
	return &Mem{
		ns:    map[string]*inode{},
		dns:   map[string]*inode{},
		dirs:  map[string]struct{}{".": {}, "/": {}},
		rng:   rand.New(rand.NewSource(seed)),
		limit: -1,
	}
}

// SetLimit caps the total number of bytes stored (negative disables the cap).
func (m *Mem) SetLimit(n int64) {
	m.mu.Lock()
	m.limit = n
	m.mu.Unlock()
}

// Used returns the total bytes currently stored.
func (m *Mem) Used() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.usedLocked()
}

func (m *Mem) usedLocked() int64 {
	seen := map[*inode]struct{}{}
	var n int64
	for _, in := range m.ns {
		if _, ok := seen[in]; ok {
			continue
		}
		seen[in] = struct{}{}
		n += int64(len(in.data))
	}
	return n
}

// Crash simulates power loss.
func (m *Mem) Crash() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.epoch++
	newNS := map[string]*inode{}
	done := map[*inode]struct{}{}
	for name, in := range m.dns {
		newNS[name] = in
		if _, ok := done[in]; ok {
			continue
		}
		done[in] = struct{}{}
		kept := in.durable
		if len(in.data) > len(in.durable) && bytes.HasPrefix(in.data, in.durable) {
			extra := m.rng.Intn(len(in.data) - len(in.durable) + 1)
			kept = append([]byte(nil), in.data[:len(in.durable)+extra]...)
			if extra > 0 && m.rng.Float64() < m.TornGarble {
				k := 1 + m.rng.Intn(minInt(extra, 8))
				for i := 0; i < k; i++ {
					kept[len(kept)-1-i] = byte(m.rng.Intn(256))
				}
			}
		}
		in.data = append([]byte(nil), kept...)
		in.durable = append([]byte(nil), kept...)
	}
	m.ns = newNS
	m.dns = make(map[string]*inode, len(newNS))
	for k, v := range newNS {
		m.dns[k] = v
	}
}

// Corrupt overwrites the byte at offset off of name with its bitwise complement.
func (m *Mem) Corrupt(name string, off int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	in, ok := m.ns[clean(name)]
	if !ok || off < 0 || off >= int64(len(in.data)) {
		return errors.New("vfs: corrupt target out of range")
	}
	in.data[off] ^= 0xFF
	if off < int64(len(in.durable)) {
		in.durable[off] ^= 0xFF
	}
	return nil
}

func clean(name string) string { return path.Clean(name) }

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

type memFile struct {
	m     *Mem
	name  string
	in    *inode
	epoch int
}

func (m *Mem) hook(op, name string) error {
	if m.Hook != nil {
		return m.Hook(op, name)
	}
	return nil
}

func (m *Mem) Open(name string, create bool) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	name = clean(name)
	if err := m.hook("open", name); err != nil {
		return nil, err
	}
	in, ok := m.ns[name]
	if !ok {
		if !create {
			return nil, &pathError{"open", name, ErrNotExist}
		}
		if _, d := m.dirs[path.Dir(name)]; !d {
			return nil, &pathError{"open", name, ErrNotExist}
		}
		in = &inode{}
		m.ns[name] = in
	}
	return &memFile{m: m, name: name, in: in, epoch: m.epoch}, nil
}

type pathError struct {
	op, path string
	err      error
}

func (e *pathError) Error() string { return e.op + " " + e.path + ": " + e.err.Error() }
func (e *pathError) Unwrap() error { return e.err }

func (m *Mem) Remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	name = clean(name)
	if err := m.hook("remove", name); err != nil {
		return err
	}
	if _, ok := m.ns[name]; !ok {
		return &pathError{"remove", name, ErrNotExist}
	}
	delete(m.ns, name)
	return nil
}

func (m *Mem) Rename(a, b string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, b = clean(a), clean(b)
	if err := m.hook("rename", a); err != nil {
		return err
	}
	in, ok := m.ns[a]
	if !ok {
		return &pathError{"rename", a, ErrNotExist}
	}
	m.ns[b] = in
	delete(m.ns, a)
	return nil
}

func (m *Mem) MkdirAll(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	dir = clean(dir)
	for d := dir; ; d = path.Dir(d) {
		m.dirs[d] = struct{}{}
		if d == "." || d == "/" {
			break
		}
	}
	return nil
}

func (m *Mem) List(dir string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	dir = clean(dir)
	if _, ok := m.dirs[dir]; !ok {
		return nil, &pathError{"list", dir, ErrNotExist}
	}
	set := map[string]struct{}{}
	for name := range m.ns {
		if path.Dir(name) == dir {
			set[path.Base(name)] = struct{}{}
		}
	}
	for d := range m.dirs {
		if d != dir && path.Dir(d) == dir {
			set[path.Base(d)] = struct{}{}
		}
	}
	return sortedKeys(set), nil
}

func (m *Mem) Exists(name string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	name = clean(name)
	if _, ok := m.ns[name]; ok {
		return true
	}
	_, ok := m.dirs[name]
	return ok
}

func (m *Mem) SyncDir(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	dir = clean(dir)
	if err := m.hook("syncdir", dir); err != nil {
		return err
	}
	for name := range m.dns {
		if path.Dir(name) == dir {
			if _, ok := m.ns[name]; !ok {
				delete(m.dns, name)
			}
		}
	}
	for name, in := range m.ns {
		if path.Dir(name) == dir {
			m.dns[name] = in
		}
	}
	return nil
}

func (m *Mem) ReadFile(name string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	in, ok := m.ns[clean(name)]
	if !ok {
		return nil, &pathError{"read", name, ErrNotExist}
	}
	return append([]byte(nil), in.data...), nil
}

// Paths returns all live file paths with the given prefix (diagnostics).
func (m *Mem) Paths(prefix string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	set := map[string]struct{}{}
	for n := range m.ns {
		if strings.HasPrefix(n, prefix) {
			set[n] = struct{}{}
		}
	}
	return sortedKeys(set)
}

func (f *memFile) check() error {
	if f.epoch != f.m.epoch {
		return ErrCrashed
	}
	return nil
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check(); err != nil {
		return 0, err
	}
	if off >= int64(len(f.in.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.in.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memFile) Append(p []byte) (int, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check(); err != nil {
		return 0, err
	}
	if err := f.m.hook("append", f.name); err != nil {
		return 0, err
	}
	var werr error
	if f.m.limit >= 0 {
		free := f.m.limit - f.m.usedLocked()
		if free < int64(len(p)) {
			if free < 0 {
				free = 0
			}
			p = p[:free]
			werr = ErrNoSpace
		}
	}
	f.in.data = append(f.in.data, p...)
	return len(p), werr
}

func (f *memFile) Truncate(size int64) error {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check(); err != nil {
		return err
	}
	if err := f.m.hook("truncate", f.name); err != nil {
		return err
	}
	if size < 0 || size > int64(len(f.in.data)) {
		return errors.New("vfs: bad truncate size")
	}
	f.in.data = f.in.data[:size]
	return nil
}

func (f *memFile) Sync() error {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check(); err != nil {
		return err
	}
	if err := f.m.hook("sync", f.name); err != nil {
		return err
	}
	f.in.durable = append(f.in.durable[:0], f.in.data...)
	f.m.Syncs++
	return nil
}

func (f *memFile) Size() int64 {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	return int64(len(f.in.data))
}

func (f *memFile) Close() error { return nil }
