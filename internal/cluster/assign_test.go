package cluster

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

func mkInput(r *rand.Rand, members, topics int, uniform bool) AssignInput {
	in := AssignInput{Members: map[string][]string{}, Partitions: map[string]int32{}, Previous: map[string][]TP{}}
	var names []string
	for i := 0; i < topics; i++ {
		n := fmt.Sprintf("t%d", i)
		names = append(names, n)
		in.Partitions[n] = int32(r.Intn(9))
	}
	for i := 0; i < members; i++ {
		var subs []string
		for _, n := range names {
			if uniform || r.Intn(3) != 0 {
				subs = append(subs, n)
			}
		}
		in.Members[fmt.Sprintf("m%02d", i)] = subs
	}
	return in
}

func validate(t *testing.T, name string, in AssignInput, out map[string][]TP) {
	t.Helper()
	owner := map[TP]string{}
	for id, tps := range out {
		if _, ok := in.Members[id]; !ok {
			t.Fatalf("%s: assignment for unknown member %s", name, id)
		}
		for _, tp := range tps {
			if prev, dup := owner[tp]; dup {
				t.Fatalf("%s: %v assigned to %s and %s", name, tp, prev, id)
			}
			owner[tp] = id
			if !subscribed(in.Members[id], tp.Topic) {
				t.Fatalf("%s: %s holds %v without subscribing", name, id, tp)
			}
			if tp.Partition < 0 || tp.Partition >= in.Partitions[tp.Topic] {
				t.Fatalf("%s: nonexistent %v", name, tp)
			}
		}
	}
	for topic, n := range in.Partitions {
		any := false
		for _, ts := range in.Members {
			if subscribed(ts, topic) {
				any = true
			}
		}
		if !any {
			continue
		}
		for p := int32(0); p < n; p++ {
			if _, ok := owner[TP{topic, p}]; !ok {
				t.Fatalf("%s: %s/%d unassigned although subscribed", name, topic, p)
			}
		}
	}
}

func TestAssignorsAreValidPartitionsOfTheWork(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 400; i++ {
		in := mkInput(r, 1+r.Intn(7), 1+r.Intn(4), i%2 == 0)
		for _, name := range []string{"range", "roundrobin", "sticky", "unknown"} {
			validate(t, name, in, Assign(name, in))
		}
	}
}

func TestAssignorsAreDeterministic(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	for i := 0; i < 50; i++ {
		in := mkInput(r, 5, 3, false)
		a, b := fmt.Sprint(sortedAssign(Assign("sticky", in))), fmt.Sprint(sortedAssign(Assign("sticky", in)))
		if a != b {
			t.Fatal("sticky assignor is not a pure function of its input")
		}
	}
}

func sortedAssign(m map[string][]TP) []string {
	var out []string
	for id, tps := range m {
		out = append(out, fmt.Sprintf("%s=%v", id, tps))
	}
	sort.Strings(out)
	return out
}

func spread(out map[string][]TP) (lo, hi int) {
	lo = 1 << 30
	for _, tps := range out {
		if len(tps) < lo {
			lo = len(tps)
		}
		if len(tps) > hi {
			hi = len(tps)
		}
	}
	return
}

func TestBalanceWhenEveryoneSubscribesAlike(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	for i := 0; i < 300; i++ {
		in := mkInput(r, 1+r.Intn(6), 1+r.Intn(3), true)
		for _, name := range []string{"roundrobin", "sticky"} {
			if lo, hi := spread(Assign(name, in)); hi-lo > 1 {
				t.Fatalf("%s unbalanced %d..%d for %v", name, lo, hi, in.Partitions)
			}
		}
	}
}

func TestRangeGivesContiguousRanges(t *testing.T) {
	in := AssignInput{Members: map[string][]string{"a": {"t"}, "b": {"t"}, "c": {"t"}}, Partitions: map[string]int32{"t": 8}}
	out := AssignRange(in)
	if fmt.Sprint(out["a"]) != "[t/0 t/1 t/2]" || fmt.Sprint(out["b"]) != "[t/3 t/4 t/5]" || fmt.Sprint(out["c"]) != "[t/6 t/7]" {
		t.Fatalf("range: %v", out)
	}
}

func TestRoundRobinSkipsNonSubscribers(t *testing.T) {
	in := AssignInput{Members: map[string][]string{"a": {"x"}, "b": {"x", "y"}}, Partitions: map[string]int32{"x": 3, "y": 3}}
	out := AssignRoundRobin(in)
	validate(t, "rr", in, out)
	for _, tp := range out["a"] {
		if tp.Topic != "x" {
			t.Fatalf("a got %v", tp)
		}
	}
	if len(out["a"])+len(out["b"]) != 6 {
		t.Fatalf("%v", out)
	}
}

func TestStickyMovesAsLittleAsPossible(t *testing.T) {
	in := AssignInput{Members: map[string][]string{"a": {"t"}, "b": {"t"}}, Partitions: map[string]int32{"t": 8}, Previous: map[string][]TP{}}
	first := AssignSticky(in)
	in.Previous = first
	// A third member joins: only the partitions it takes may move.
	in.Members["c"] = []string{"t"}
	second := AssignSticky(in)
	validate(t, "sticky", in, second)
	moved := 0
	for id, tps := range first {
		kept := map[TP]bool{}
		for _, tp := range second[id] {
			kept[tp] = true
		}
		for _, tp := range tps {
			if !kept[tp] {
				moved++
			}
		}
	}
	if moved != len(second["c"]) {
		t.Fatalf("moved %d partitions, new member took %d", moved, len(second["c"]))
	}
	if lo, hi := spread(second); hi-lo > 1 {
		t.Fatalf("unbalanced %d..%d", lo, hi)
	}
	// A member leaving hands over only its own partitions.
	delete(in.Members, "a")
	in.Previous = second
	third := AssignSticky(in)
	validate(t, "sticky", in, third)
	for _, id := range []string{"b", "c"} {
		have := map[TP]bool{}
		for _, tp := range third[id] {
			have[tp] = true
		}
		for _, tp := range second[id] {
			if !have[tp] {
				t.Fatalf("%s lost %v although it kept its seat", id, tp)
			}
		}
	}
	if len(AssignSticky(AssignInput{})) != 0 {
		t.Fatal("empty input")
	}
}
