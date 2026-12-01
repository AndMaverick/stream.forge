package raft

import (
	"testing"

	"streamforge/internal/vfs"
)

func ents(from, to, term uint64) []Entry {
	var out []Entry
	for i := from; i <= to; i++ {
		out = append(out, Entry{Index: i, Term: term, Data: []byte{byte(i)}})
	}
	return out
}

func TestStorageReplayAfterCrash(t *testing.T) {
	for seed := int64(0); seed < 100; seed++ {
		fs := vfs.NewMem(seed)
		fs.TornGarble = 0.5
		st, err := OpenStorage(fs, "w", Membership{Voters: []ID{1, 2, 3}})
		if err != nil {
			t.Fatal(err)
		}
		st.SetHardState(HardState{Term: 2, Vote: 3})
		st.Append(ents(1, 10, 1))
		st.Sync()
		st.Append(ents(8, 12, 2)) // overwrites 8..10, unsynced
		fs.Crash()
		st2, err := OpenStorage(fs, "w", Membership{})
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		// Entries 8..10 were overwritten by an unsynced truncate, so only the
		// prefix below the overwrite point is guaranteed.
		if st2.LastIndex() < 7 {
			t.Fatalf("seed %d: synced entries lost, last=%d", seed, st2.LastIndex())
		}
		if st2.HardState() != (HardState{Term: 2, Vote: 3}) {
			t.Fatalf("seed %d: hard state %+v", seed, st2.HardState())
		}
		for i := uint64(1); i <= st2.LastIndex(); i++ {
			if tm, err := st2.Term(i); err != nil || (tm != 1 && tm != 2) {
				t.Fatalf("seed %d: bad term at %d", seed, i)
			}
		}
		if got := st2.Snapshot().Members.Voters; len(got) != 3 {
			t.Fatalf("members lost: %v", got)
		}
	}
}

func TestStorageCompactAndInstallSnapshot(t *testing.T) {
	fs := vfs.NewMem(1)
	st, _ := OpenStorage(fs, "w", Membership{Voters: []ID{1}})
	st.Append(ents(1, 20, 1))
	if err := st.Compact(12, Membership{Voters: []ID{1, 2}}); err != nil {
		t.Fatal(err)
	}
	if st.FirstIndex() != 13 || st.LastIndex() != 20 {
		t.Fatalf("%d..%d", st.FirstIndex(), st.LastIndex())
	}
	if _, err := st.Term(5); err != ErrCompacted {
		t.Fatalf("%v", err)
	}
	if tm, _ := st.Term(12); tm != 1 {
		t.Fatal("snapshot term")
	}
	if _, err := st.Slice(10, 15, 1<<20); err != ErrCompacted {
		t.Fatalf("%v", err)
	}
	st.Close()
	st2, _ := OpenStorage(fs, "w", Membership{})
	if st2.Snapshot().Index != 12 || st2.LastIndex() != 20 || len(st2.Snapshot().Members.Voters) != 2 {
		t.Fatalf("reopen: %+v last=%d", st2.Snapshot(), st2.LastIndex())
	}
	// Snapshot with matching term keeps the suffix; mismatching term drops everything.
	st2.InstallSnapshot(SnapshotMeta{Index: 15, Term: 1, Members: Membership{Voters: []ID{1}}})
	if st2.LastIndex() != 20 || st2.FirstIndex() != 16 {
		t.Fatalf("matching-term install: %d..%d", st2.FirstIndex(), st2.LastIndex())
	}
	st2.InstallSnapshot(SnapshotMeta{Index: 18, Term: 9, Members: Membership{Voters: []ID{1}}})
	if st2.LastIndex() != 18 {
		t.Fatalf("mismatching-term install must drop the log, last=%d", st2.LastIndex())
	}
}

func TestStorageRejectsGapsAndCorruptTail(t *testing.T) {
	fs := vfs.NewMem(1)
	st, _ := OpenStorage(fs, "w", Membership{Voters: []ID{1}})
	st.Append(ents(1, 5, 1))
	if err := st.Append(ents(8, 9, 1)); err == nil {
		t.Fatal("gap must be rejected")
	}
	st.Sync()
	fs.SyncDir("w")
	// Flip a byte near the end: the last record is dropped, earlier ones survive.
	size := int64(0)
	if b, _ := fs.ReadFile("w/raft.wal"); b != nil {
		size = int64(len(b))
	}
	fs.Corrupt("w/raft.wal", size-1)
	st2, err := OpenStorage(fs, "w", Membership{})
	if err != nil {
		t.Fatal(err)
	}
	if st2.LastIndex() != 4 {
		t.Fatalf("last=%d, want 4", st2.LastIndex())
	}
}
