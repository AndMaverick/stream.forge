package streams

import (
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"time"

	"streamforge/client"
)

func ms(n int64) time.Duration { return time.Duration(n) * time.Millisecond }

func TestAssigners(t *testing.T) {
	tm := Tumbling(ms(100))
	for _, c := range []struct {
		ts   int64
		want Window
	}{{0, Window{0, 100}}, {99, Window{0, 100}}, {100, Window{100, 200}}, {-1, Window{-100, 0}}, {-100, Window{-100, 0}}, {-101, Window{-200, -100}}} {
		if got := tm.Assign(c.ts); len(got) != 1 || got[0] != c.want {
			t.Errorf("tumbling %d: %v want %v", c.ts, got, c.want)
		}
	}
	sl := Sliding(ms(100), ms(50))
	if got := sl.Assign(120); !reflect.DeepEqual(got, []Window{{50, 150}, {100, 200}}) {
		t.Errorf("sliding 120: %v", got)
	}
	if got := sl.Assign(100); !reflect.DeepEqual(got, []Window{{50, 150}, {100, 200}}) {
		t.Errorf("sliding 100: %v", got)
	}
	if got := sl.Assign(-10); !reflect.DeepEqual(got, []Window{{-100, 0}, {-50, 50}}) {
		t.Errorf("sliding -10: %v", got)
	}
	for ts := int64(-500); ts < 500; ts++ { // membership property
		for _, w := range Sliding(ms(70), ms(20)).Assign(ts) {
			if !w.Contains(ts) {
				t.Fatalf("window %v does not contain %d", w, ts)
			}
		}
		n := len(Sliding(ms(70), ms(20)).Assign(ts))
		if n != 3 && n != 4 {
			t.Fatalf("event %d in %d windows", ts, n)
		}
	}
	if got := Session(ms(30)).Assign(10); !reflect.DeepEqual(got, []Window{{10, 40}}) || !Session(ms(1)).Merging() || tm.Merging() || sl.Merging() {
		t.Errorf("session: %v", got)
	}
	for _, f := range []func(){func() { Tumbling(0) }, func() { Sliding(ms(10), ms(20)) }, func() { Sliding(ms(10), 0) }, func() { Session(0) }} {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("bad assigner accepted")
				}
			}()
			f()
		}()
	}
}

type ev struct {
	k  string
	v  float64
	ts int64
}

func TestTumblingCountFiresOnWatermark(t *testing.T) {
	w := NewWindower[string, ev, int64](WindowConfig{Assigner: Tumbling(ms(100))}, Count[ev]())
	for _, e := range []ev{{"a", 1, 10}, {"a", 1, 50}, {"b", 1, 60}, {"a", 1, 120}} {
		if !w.Add(e.k, e, e.ts) {
			t.Fatal("rejected")
		}
	}
	if out := w.Advance(99); len(out) != 0 {
		t.Fatalf("fired early: %v", out)
	}
	out := w.Advance(100)
	if len(out) != 2 || out[0].Key != "a" || out[0].Value != 2 || out[1].Key != "b" || out[1].Value != 1 || out[0].Refinement {
		t.Fatalf("first window: %+v", out)
	}
	if out := w.Advance(100); len(out) != 0 {
		t.Fatalf("emitted twice: %v", out)
	}
	if w.Open() != 1 {
		t.Fatalf("open windows %d, want 1 (closed ones are purged)", w.Open())
	}
	out = w.Drain()
	if len(out) != 1 || out[0].Window != (Window{100, 200}) || out[0].Value != 1 {
		t.Fatalf("drain: %+v", out)
	}
	if w.Watermark() != math.MaxInt64 {
		t.Fatal("watermark")
	}
}

func TestLateEventsAndAllowedLateness(t *testing.T) {
	w := NewWindower[string, ev, int64](WindowConfig{Assigner: Tumbling(ms(100)), AllowedLateness: ms(50)}, Count[ev]())
	w.Add("a", ev{}, 10)
	w.Advance(100) // emits [0,100)
	// Within the allowed lateness: applied and re-emitted as a refinement.
	if !w.Add("a", ev{}, 20) {
		t.Fatal("event within allowed lateness rejected")
	}
	out := w.Advance(120)
	if len(out) != 1 || !out[0].Refinement || out[0].Value != 2 || out[0].Count != 2 {
		t.Fatalf("refinement: %+v", out)
	}
	// Past end+lateness the window is gone and the event is late.
	w.Advance(150)
	if w.Open() != 0 {
		t.Fatalf("window not purged: %d open", w.Open())
	}
	if w.Add("a", ev{}, 30) {
		t.Fatal("late event accepted")
	}
	if w.LateCount() != 1 {
		t.Fatalf("late count %d", w.LateCount())
	}
	if out := w.Advance(1000); len(out) != 0 {
		t.Fatalf("late event changed output: %v", out)
	}
	// A lower watermark never moves the clock back.
	w.Advance(10)
	if w.Watermark() != 1000 {
		t.Fatalf("watermark moved back to %d", w.Watermark())
	}
}

func TestSlidingEventInSeveralWindows(t *testing.T) {
	w := NewWindower[string, ev, float64](WindowConfig{Assigner: Sliding(ms(100), ms(50))}, Sum(func(e ev) float64 { return e.v }))
	w.Add("k", ev{v: 2}, 120)
	w.Add("k", ev{v: 3}, 60)
	out := w.Drain()
	got := map[Window]float64{}
	for _, o := range out {
		got[o.Window] = o.Value
	}
	want := map[Window]float64{{0, 100}: 3, {50, 150}: 5, {100, 200}: 2}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestSessionWindowsMerge(t *testing.T) {
	w := NewWindower[string, ev, int64](WindowConfig{Assigner: Session(ms(30))}, Count[ev]())
	w.Add("u", ev{}, 0)   // [0,30)
	w.Add("u", ev{}, 100) // [100,130)
	w.Add("u", ev{}, 20)  // extends the first: [0,50)
	if w.Open() != 2 {
		t.Fatalf("open %d, want 2 sessions", w.Open())
	}
	w.Add("u", ev{}, 60) // [60,90) joins neither (50 < 60, 90 < 100)
	if w.Open() != 3 {
		t.Fatalf("open %d, want 3", w.Open())
	}
	w.Add("u", ev{}, 75) // [75,105) bridges [60,90) and [100,130)
	if w.Open() != 2 {
		t.Fatalf("open %d after bridging, want 2", w.Open())
	}
	out := w.Advance(60) // only [0,50) has closed
	if len(out) != 1 || out[0].Window != (Window{0, 50}) || out[0].Value != 2 {
		t.Fatalf("first session: %+v", out)
	}
	out = w.Drain()
	if len(out) != 1 || out[0].Window != (Window{60, 130}) || out[0].Value != 3 {
		t.Fatalf("bridged session: %+v", out)
	}
	// Different keys never merge.
	w2 := NewWindower[string, ev, int64](WindowConfig{Assigner: Session(ms(30))}, Count[ev]())
	w2.Add("a", ev{}, 0)
	w2.Add("b", ev{}, 5)
	if len(w2.Drain()) != 2 {
		t.Fatal("sessions of different keys merged")
	}
}

func TestSessionRefinementAfterFiring(t *testing.T) {
	w := NewWindower[string, ev, int64](WindowConfig{Assigner: Session(ms(30)), AllowedLateness: ms(100)}, Count[ev]())
	w.Add("u", ev{}, 0)
	w.Advance(30)
	w.Add("u", ev{}, 25) // extends the fired session to [0,55)
	if out := w.Advance(40); len(out) != 0 {
		t.Fatalf("extended session emitted before it closed again: %+v", out)
	}
	out := w.Advance(55)
	if len(out) != 1 || !out[0].Refinement || out[0].Window != (Window{0, 55}) || out[0].Value != 2 {
		t.Fatalf("session refinement: %+v", out)
	}
}

func TestAggregators(t *testing.T) {
	f := func(e ev) float64 { return e.v }
	run := func(vals ...float64) (MinMax, MinMax, Mean) {
		mn, mx, av := Min(f), Max(f), Avg(f)
		a, b, c := mn.Init(), mx.Init(), av.Init()
		for _, v := range vals {
			a, b, c = mn.Add(a, ev{v: v}), mx.Add(b, ev{v: v}), av.Add(c, ev{v: v})
		}
		return a, b, c
	}
	mn, mx, av := run(3, -1, 7)
	if mn.Val != -1 || mx.Val != 7 || av.Value() != 3 {
		t.Fatalf("%v %v %v", mn, mx, av)
	}
	if (Mean{}).Value() != 0 {
		t.Fatal("empty mean")
	}
	m := Min(f)
	if got := m.Merge(MinMax{}, MinMax{true, 5}); got.Val != 5 || !got.Set {
		t.Fatal("merge into empty")
	}
	if got := m.Merge(MinMax{true, 2}, MinMax{}); got.Val != 2 {
		t.Fatal("merge empty")
	}
	if got := Count[ev]().Merge(2, 3); got != 5 {
		t.Fatal("count merge")
	}
	if got := Avg(f).Merge(Mean{4, 2}, Mean{6, 2}); got.Value() != 2.5 {
		t.Fatal("avg merge")
	}
}

func TestSessionWindowerNeedsMerge(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("session windower without Merge accepted")
		}
	}()
	NewWindower[string, ev, int64](WindowConfig{Assigner: Session(ms(10))}, Aggregator[ev, int64]{Init: func() int64 { return 0 }, Add: func(a int64, _ ev) int64 { return a + 1 }})
}

// A random disordered stream, a watermark bound at least as large as the
// disorder, and results compared to a brute force computation: nothing is late
// and every window's count and sum are exact, for tumbling and sliding windows.
func TestWindowerMatchesOracleOnDisorderedStream(t *testing.T) {
	for _, assigner := range []Assigner{Tumbling(ms(100)), Sliding(ms(100), ms(25))} {
		for seed := int64(1); seed <= 20; seed++ {
			rng := rand.New(rand.NewSource(seed))
			const disorder = 80
			var events []ev
			for i := 0; i < 400; i++ {
				// Event times trail a steadily advancing clock by up to 70 ms, so a
				// bound of 80 ms covers the disorder.
				base := int64(i)*7 + 1000
				events = append(events, ev{k: fmt.Sprintf("k%d", rng.Intn(4)), v: float64(rng.Intn(10)), ts: base - int64(rng.Intn(71))})
			}
			w := NewWindower[string, ev, float64](WindowConfig{Assigner: assigner}, Sum(func(e ev) float64 { return e.v }))
			got := map[string]float64{}
			var maxTS int64 = math.MinInt64
			collect := func(outs []Output[string, float64]) {
				for _, o := range outs {
					got[fmt.Sprintf("%s%v", o.Key, o.Window)] = o.Value
				}
			}
			for _, e := range events {
				if !w.Add(e.k, e, e.ts) {
					t.Fatalf("seed %d: event %d rejected as late", seed, e.ts)
				}
				if e.ts > maxTS {
					maxTS = e.ts
				}
				collect(w.Advance(maxTS - disorder))
			}
			collect(w.Drain())
			want := map[string]float64{}
			for _, e := range events {
				for _, win := range assigner.Assign(e.ts) {
					want[fmt.Sprintf("%s%v", e.k, win)] += e.v
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("seed %d %T: results differ from the oracle (%d vs %d windows)", seed, assigner, len(got), len(want))
			}
		}
	}
}

func TestSnapshotRestoreEquivalence(t *testing.T) {
	for _, assigner := range []Assigner{Tumbling(ms(50)), Sliding(ms(60), ms(20)), Session(ms(25))} {
		rng := rand.New(rand.NewSource(7))
		var events []ev
		for i := 0; i < 300; i++ {
			events = append(events, ev{k: fmt.Sprintf("k%d", rng.Intn(3)), v: 1, ts: int64(i*5 + rng.Intn(20))})
		}
		mk := func() *Windower[string, ev, int64] {
			return NewWindower[string, ev, int64](WindowConfig{Assigner: assigner, AllowedLateness: ms(10)}, Count[ev]())
		}
		drive := func(w *Windower[string, ev, int64], evs []ev, from int, collect func([]Output[string, int64])) {
			for i, e := range evs {
				w.Add(e.k, e, e.ts)
				if (from+i)%10 == 0 {
					collect(w.Advance(e.ts - 30))
				}
			}
		}
		var straight, resumed []Output[string, int64]
		a := mk()
		drive(a, events, 0, func(o []Output[string, int64]) { straight = append(straight, o...) })
		straight = append(straight, a.Drain()...)

		b := mk()
		drive(b, events[:137], 0, func(o []Output[string, int64]) { resumed = append(resumed, o...) })
		snap, err := b.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		again, _ := b.Snapshot()
		if string(snap) != string(again) {
			t.Fatal("snapshot is not deterministic")
		}
		c := mk()
		if err := c.Restore(snap); err != nil {
			t.Fatal(err)
		}
		drive(c, events[137:], 137, func(o []Output[string, int64]) { resumed = append(resumed, o...) })
		resumed = append(resumed, c.Drain()...)
		if !reflect.DeepEqual(straight, resumed) {
			t.Fatalf("%T: results after snapshot and restore differ (%d vs %d outputs)", assigner, len(straight), len(resumed))
		}
	}
	w := NewWindower[string, ev, int64](WindowConfig{Assigner: Tumbling(ms(10))}, Count[ev]())
	if err := w.Restore([]byte("{nope")); err == nil {
		t.Fatal("corrupt snapshot accepted")
	}
}

func TestWatermarkTracker(t *testing.T) {
	now := time.Unix(1000, 0)
	tr := NewWatermarkTracker(ms(10), 0)
	p0, p1 := client.TP{Topic: "t", Partition: 0}, client.TP{Topic: "t", Partition: 1}
	if tr.Current(now) != NoTime {
		t.Fatal("watermark before any event")
	}
	tr.Register(p0, now)
	tr.Register(p1, now)
	tr.Observe(p0, 100, now)
	if tr.Current(now) != NoTime {
		t.Fatal("a partition without data must hold the watermark back")
	}
	tr.Observe(p1, 60, now)
	if got := tr.Current(now); got != 50 {
		t.Fatalf("watermark %d, want min(100,60)-10 = 50", got)
	}
	tr.Observe(p1, 40, now) // out of order, no effect
	tr.Observe(p0, NoTime, now)
	if got := tr.Current(now); got != 50 {
		t.Fatalf("watermark %d after a late event", got)
	}
	tr.SetIdle(p1, true) // idle partition no longer holds it back
	if got := tr.Current(now); got != 90 {
		t.Fatalf("watermark %d with p1 idle, want 90", got)
	}
	tr.Observe(p1, 70, now) // wakes up; the watermark does not regress
	if got := tr.Current(now); got != 90 {
		t.Fatalf("watermark regressed to %d", got)
	}
	st := tr.State()
	tr2 := NewWatermarkTracker(ms(10), 0)
	tr2.Restore(st, now)
	if got := tr2.Current(now); got != 90 {
		t.Fatalf("restored watermark %d", got)
	}
	if p, ok := parseTP("a/b/12"); !ok || p.Topic != "a/b" || p.Partition != 12 {
		t.Fatal("parseTP")
	}
	if _, ok := parseTP("nope"); ok {
		t.Fatal("parseTP accepted garbage")
	}
}

func TestWatermarkAutomaticIdleness(t *testing.T) {
	now := time.Unix(1000, 0)
	tr := NewWatermarkTracker(0, 5*time.Second)
	p0, p1 := client.TP{Topic: "t", Partition: 0}, client.TP{Topic: "t", Partition: 1}
	tr.Register(p0, now)
	tr.Register(p1, now)
	tr.Observe(p0, 500, now)
	if tr.Current(now) != NoTime {
		t.Fatal("p1 never saw data and is not idle yet")
	}
	later := now.Add(6 * time.Second)
	tr.Observe(p0, 600, later)
	if got := tr.Current(later); got != 600 {
		t.Fatalf("watermark %d, want 600 once p1 is silent for 5s", got)
	}
}

func TestStages(t *testing.T) {
	type in struct{ s string }
	parse := Map(func(e Event[in]) (int, error) {
		if e.Value.s == "bad" {
			return 0, fmt.Errorf("unparsable")
		}
		return len(e.Value.s), nil
	})
	even := Filter(func(e Event[int]) bool { return e.Value%2 == 0 })
	dup := FlatMap(func(e Event[int]) ([]string, error) { return []string{"x", "y"}, nil })
	pipeline := Chain(Chain(parse, even), dup)
	var got []string
	run := func(s string) error {
		return pipeline(Event[in]{Key: []byte("k"), Value: in{s}, Time: 5}, func(e Event[string]) {
			if e.Time != 5 || string(e.Key) != "k" {
				t.Errorf("metadata lost: %+v", e)
			}
			got = append(got, e.Value)
		})
	}
	for _, s := range []string{"ab", "abc", "bad"} {
		_ = run(s)
	}
	if err := run("bad"); err == nil {
		t.Fatal("error swallowed")
	}
	sort.Strings(got)
	if fmt.Sprint(got) != "[x y]" {
		t.Fatalf("got %v", got)
	}
	re := Rekey(func(e Event[int]) []byte { return []byte("new") })
	_ = re(Event[int]{Key: []byte("old")}, func(e Event[int]) {
		if string(e.Key) != "new" {
			t.Fatal("rekey")
		}
	})
}
