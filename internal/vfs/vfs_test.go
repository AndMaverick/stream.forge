package vfs

import (
	"bytes"
	"errors"
	"testing"
)

func TestMemBasicAndCrashDropsUnsynced(t *testing.T) {
	m := NewMem(1)
	m.MkdirAll("d")
	f, _ := m.Open("d/a", true)
	f.Append([]byte("hello"))
	f.Sync()
	m.SyncDir("d")
	f.Append([]byte("world"))
	m.Crash()
	data, err := m.ReadFile("d/a")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix([]byte("helloworld"), data) || len(data) < 5 {
		t.Fatalf("after crash got %q", data)
	}
	if _, err := f.Append([]byte("x")); !errors.Is(err, ErrCrashed) {
		t.Fatalf("stale handle should fail, got %v", err)
	}
}

func TestMemUnsyncedDirEntryLostOnCrash(t *testing.T) {
	m := NewMem(1)
	m.MkdirAll("d")
	f, _ := m.Open("d/a", true)
	f.Append([]byte("x"))
	f.Sync()
	m.Crash()
	if m.Exists("d/a") {
		t.Fatal("file whose directory entry was never synced must vanish")
	}
}

func TestMemRenameDurability(t *testing.T) {
	m := NewMem(1)
	m.MkdirAll("d")
	if err := WriteFileAtomic(m, "d/state", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	f, _ := m.Open("d/state.tmp", true)
	f.Append([]byte("v2"))
	f.Sync()
	m.Rename("d/state.tmp", "d/state") // directory not synced
	m.Crash()
	got, _ := m.ReadFile("d/state")
	if string(got) != "v1" {
		t.Fatalf("unsynced rename must be lost, got %q", got)
	}
}

func TestMemDiskLimitPartialWrite(t *testing.T) {
	m := NewMem(1)
	m.MkdirAll("d")
	f, _ := m.Open("d/a", true)
	m.SetLimit(10)
	n, err := f.Append(make([]byte, 15))
	if !errors.Is(err, ErrNoSpace) || n != 10 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if err := f.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Append(make([]byte, 10)); err != nil {
		t.Fatal(err)
	}
}

func TestMemTornTailIsPrefixOfUnsynced(t *testing.T) {
	for seed := int64(0); seed < 50; seed++ {
		m := NewMem(seed)
		m.TornGarble = 0
		m.MkdirAll("d")
		f, _ := m.Open("d/a", true)
		f.Append([]byte("AAAA"))
		f.Sync()
		m.SyncDir("d")
		f.Append([]byte("BBBBBBBB"))
		m.Crash()
		got, _ := m.ReadFile("d/a")
		if !bytes.HasPrefix([]byte("AAAABBBBBBBB"), got) || len(got) < 4 {
			t.Fatalf("seed %d: %q", seed, got)
		}
	}
}

func TestMemHookInjectsFailure(t *testing.T) {
	m := NewMem(1)
	m.MkdirAll("d")
	f, _ := m.Open("d/a", true)
	m.Hook = func(op, name string) error {
		if op == "sync" {
			return ErrIO
		}
		return nil
	}
	if err := f.Sync(); !errors.Is(err, ErrIO) {
		t.Fatal(err)
	}
}

func TestMemCorruptAndList(t *testing.T) {
	m := NewMem(1)
	m.MkdirAll("d/sub")
	f, _ := m.Open("d/a", true)
	f.Append([]byte{1, 2, 3})
	if err := m.Corrupt("d/a", 1); err != nil {
		t.Fatal(err)
	}
	b, _ := m.ReadFile("d/a")
	if b[1] != 0xFD {
		t.Fatalf("%v", b)
	}
	names, _ := m.List("d")
	if len(names) != 2 || names[0] != "a" || names[1] != "sub" {
		t.Fatalf("%v", names)
	}
	if err := m.Corrupt("d/a", 99); err == nil {
		t.Fatal("expected out of range")
	}
}

func TestOSFSRoundTrip(t *testing.T) {
	dir := t.TempDir()
	var fsys FS = OS{}
	if err := WriteFileAtomic(fsys, dir+"/x", []byte("data")); err != nil {
		t.Fatal(err)
	}
	b, err := fsys.ReadFile(dir + "/x")
	if err != nil || string(b) != "data" {
		t.Fatal(err, string(b))
	}
	f, _ := fsys.Open(dir+"/y", true)
	f.Append([]byte("abc"))
	f.Append([]byte("def"))
	f.Truncate(4)
	got, _ := ReadAll(f)
	if string(got) != "abcd" || f.Size() != 4 {
		t.Fatalf("%q", got)
	}
	names, _ := fsys.List(dir)
	if len(names) != 2 {
		t.Fatal(names)
	}
	if _, err := fsys.Open(dir+"/nope", false); !errors.Is(err, ErrNotExist) {
		t.Fatal(err)
	}
}
