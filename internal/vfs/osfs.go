package vfs

import (
	"io"
	"os"
	"path/filepath"
	"sort"
)

// OS is the real filesystem.
type OS struct{}

type osFile struct {
	f    *os.File
	size int64
}

func (OS) Open(name string, create bool) (File, error) {
	flag := os.O_RDWR
	if create {
		flag |= os.O_CREATE
	}
	f, err := os.OpenFile(name, flag, 0o600)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return &osFile{f: f, size: st.Size()}, nil
}

func (OS) Remove(name string) error { return os.Remove(name) }

func (OS) Rename(a, b string) error { return os.Rename(a, b) }

func (OS) MkdirAll(dir string) error { return os.MkdirAll(dir, 0o700) }

func (OS) List(dir string) ([]string, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(ents))
	for _, e := range ents {
		out = append(out, e.Name())
	}
	sort.Strings(out)
	return out, nil
}

func (OS) Exists(name string) bool {
	_, err := os.Stat(name)
	return err == nil
}

func (OS) SyncDir(dir string) error {
	d, err := os.Open(filepath.Clean(dir))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (OS) ReadFile(name string) ([]byte, error) { return os.ReadFile(name) }

func (f *osFile) ReadAt(p []byte, off int64) (int, error) { return f.f.ReadAt(p, off) }

func (f *osFile) Append(p []byte) (int, error) {
	n, err := f.f.WriteAt(p, f.size)
	f.size += int64(n)
	return n, err
}

func (f *osFile) Truncate(size int64) error {
	if err := f.f.Truncate(size); err != nil {
		return err
	}
	f.size = size
	return nil
}

func (f *osFile) Sync() error  { return f.f.Sync() }
func (f *osFile) Size() int64  { return f.size }
func (f *osFile) Close() error { return f.f.Close() }

var _ io.ReaderAt = (*osFile)(nil)
