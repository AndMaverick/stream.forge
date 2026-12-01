// Package vfs is the filesystem abstraction used by every durable component.
// It has two implementations: OS (the real filesystem) and Mem (an in-memory
// filesystem with a crash model and fault injection used by tests and the
// deterministic cluster simulator).
package vfs

import (
	"errors"
	"os"
	"path"
	"sort"
)

var (
	// ErrNoSpace is returned when a write does not fit on the device.
	ErrNoSpace = errors.New("vfs: no space left on device")
	// ErrCrashed is returned by handles that were opened before a simulated crash.
	ErrCrashed = errors.New("vfs: handle invalidated by crash")
	// ErrIO is the generic injected I/O failure.
	ErrIO = errors.New("vfs: injected I/O error")
	// ErrNotExist aliases os.ErrNotExist so errors.Is works for both implementations.
	ErrNotExist = os.ErrNotExist
)

// File is an append-oriented file handle. Writes always go to the end.
type File interface {
	ReadAt(p []byte, off int64) (int, error)
	// Append writes p at the end of the file. It may write fewer bytes than
	// len(p) and return an error (for example ErrNoSpace).
	Append(p []byte) (int, error)
	Truncate(size int64) error
	Sync() error
	Size() int64
	Close() error
}

// FS is the set of operations the storage engine needs.
type FS interface {
	// Open opens name, creating it when create is true.
	Open(name string, create bool) (File, error)
	Remove(name string) error
	// Rename atomically replaces newname with oldname.
	Rename(oldname, newname string) error
	MkdirAll(dir string) error
	// List returns the sorted base names of the entries of dir.
	List(dir string) ([]string, error)
	Exists(name string) bool
	// SyncDir makes directory entry changes (create, rename, remove) durable.
	SyncDir(dir string) error
	ReadFile(name string) ([]byte, error)
}

// WriteFileAtomic writes data to name so that after a crash name holds either
// the complete old content or the complete new content.
func WriteFileAtomic(fsys FS, name string, data []byte) error {
	tmp := name + ".tmp"
	if fsys.Exists(tmp) {
		if err := fsys.Remove(tmp); err != nil {
			return err
		}
	}
	f, err := fsys.Open(tmp, true)
	if err != nil {
		return err
	}
	if _, err := f.Append(data); err != nil {
		f.Close()
		fsys.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		fsys.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fsys.Rename(tmp, name); err != nil {
		return err
	}
	return fsys.SyncDir(path.Dir(name))
}

// ReadAll reads the full content of f.
func ReadAll(f File) ([]byte, error) {
	n := f.Size()
	buf := make([]byte, n)
	if n == 0 {
		return buf, nil
	}
	m, err := f.ReadAt(buf, 0)
	if m == int(n) {
		return buf, nil
	}
	return buf[:m], err
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
