package streams

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"time"
)

// Window is the half open event time interval [Start, End) in milliseconds.
type Window struct{ Start, End int64 }

func (w Window) String() string { return fmt.Sprintf("[%d,%d)", w.Start, w.End) }

// Contains reports whether ts lies in the window.
func (w Window) Contains(ts int64) bool { return ts >= w.Start && ts < w.End }

// Assigner maps an event time to the windows the event belongs to.
type Assigner interface {
	Assign(ts int64) []Window
	// Merging reports a session assigner: the windows it returns are merged with
	// overlapping windows of the same key.
	Merging() bool
}

type tumbling struct{ size int64 }

// Tumbling returns fixed, non overlapping windows of the given size aligned to
// the epoch.
func Tumbling(size time.Duration) Assigner {
	if size < time.Millisecond {
		panic("streams: window size must be at least one millisecond")
	}
	return tumbling{size.Milliseconds()}
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

func (t tumbling) Assign(ts int64) []Window {
	s := floorDiv(ts, t.size) * t.size
	return []Window{{s, s + t.size}}
}
func (tumbling) Merging() bool { return false }

type sliding struct{ size, slide int64 }

// Sliding returns overlapping windows of the given size that start every slide.
// An event belongs to size/slide windows (rounded up).
func Sliding(size, slide time.Duration) Assigner {
	if slide < time.Millisecond || size < slide {
		panic("streams: sliding windows need 1ms <= slide <= size")
	}
	return sliding{size.Milliseconds(), slide.Milliseconds()}
}

func (s sliding) Assign(ts int64) []Window {
	last := floorDiv(ts, s.slide) * s.slide
	var out []Window
	for start := last; start > ts-s.size; start -= s.slide {
		out = append(out, Window{start, start + s.size})
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out
}
func (sliding) Merging() bool { return false }

type session struct{ gap int64 }

// Session returns windows that extend while events keep arriving less than gap
// apart: every event opens [ts, ts+gap) and overlapping windows of one key merge.
func Session(gap time.Duration) Assigner {
	if gap < time.Millisecond {
		panic("streams: session gap must be at least one millisecond")
	}
	return session{gap.Milliseconds()}
}
func (s session) Assign(ts int64) []Window { return []Window{{ts, ts + s.gap}} }
func (session) Merging() bool              { return true }

// Aggregator folds values of type V into an accumulator of type A. Merge is
// required for session windows (and used to combine accumulators when sessions
// merge); it may be nil otherwise.
type Aggregator[V, A any] struct {
	Init  func() A
	Add   func(acc A, v V) A
	Merge func(a, b A) A
}

// Count counts events.
func Count[V any]() Aggregator[V, int64] {
	return Aggregator[V, int64]{Init: func() int64 { return 0 }, Add: func(a int64, _ V) int64 { return a + 1 }, Merge: func(a, b int64) int64 { return a + b }}
}

// Sum adds the float64 projection of each value.
func Sum[V any](f func(V) float64) Aggregator[V, float64] {
	return Aggregator[V, float64]{Init: func() float64 { return 0 }, Add: func(a float64, v V) float64 { return a + f(v) }, Merge: func(a, b float64) float64 { return a + b }}
}

// MinMax is the accumulator of Min and Max; it is empty until Set.
type MinMax struct {
	Set bool    `json:"set"`
	Val float64 `json:"val"`
}

// Min keeps the smallest projected value.
func Min[V any](f func(V) float64) Aggregator[V, MinMax] {
	add := func(a MinMax, x float64) MinMax {
		if !a.Set || x < a.Val {
			return MinMax{true, x}
		}
		return a
	}
	return Aggregator[V, MinMax]{Init: func() MinMax { return MinMax{} }, Add: func(a MinMax, v V) MinMax { return add(a, f(v)) },
		Merge: func(a, b MinMax) MinMax {
			if !b.Set {
				return a
			}
			return add(a, b.Val)
		}}
}

// Max keeps the largest projected value.
func Max[V any](f func(V) float64) Aggregator[V, MinMax] {
	add := func(a MinMax, x float64) MinMax {
		if !a.Set || x > a.Val {
			return MinMax{true, x}
		}
		return a
	}
	return Aggregator[V, MinMax]{Init: func() MinMax { return MinMax{} }, Add: func(a MinMax, v V) MinMax { return add(a, f(v)) },
		Merge: func(a, b MinMax) MinMax {
			if !b.Set {
				return a
			}
			return add(a, b.Val)
		}}
}

// Mean is the accumulator of Avg.
type Mean struct {
	Sum float64 `json:"sum"`
	N   int64   `json:"n"`
}

// Value is the mean, or 0 for no values.
func (m Mean) Value() float64 {
	if m.N == 0 {
		return 0
	}
	return m.Sum / float64(m.N)
}

// Avg averages the projected values.
func Avg[V any](f func(V) float64) Aggregator[V, Mean] {
	return Aggregator[V, Mean]{Init: func() Mean { return Mean{} }, Add: func(a Mean, v V) Mean { return Mean{a.Sum + f(v), a.N + 1} },
		Merge: func(a, b Mean) Mean { return Mean{a.Sum + b.Sum, a.N + b.N} }}
}

// Output is the result of one window of one key.
type Output[K, A any] struct {
	Key    K
	Window Window
	Value  A
	Count  int64 // events folded into Value
	// Refinement is true when an earlier result for the same window was already
	// emitted and a late event changed it.
	Refinement bool
}

// WindowConfig configures a Windower.
type WindowConfig struct {
	Assigner Assigner
	// AllowedLateness keeps a window's state this long after its end, so that
	// late events still update it (re-emitted as refinements).
	AllowedLateness time.Duration
}

type cell[A any] struct {
	w     Window
	acc   A
	n     int64
	fired bool
	dirty bool
}

type ckey[K comparable] struct {
	k K
	s int64
	e int64
}

// Windower assigns keyed events to windows and aggregates them. It is not safe
// for concurrent use.
type Windower[K comparable, V, A any] struct {
	cfg  WindowConfig
	agg  Aggregator[V, A]
	late int64
	wm   int64

	cells map[ckey[K]]*cell[A]
	byKey map[K][]*cell[A] // session windows only, sorted by start

	// nextDue is a lower bound of the watermark at which Advance has anything to
	// do, so that Advance is O(1) while nothing is due.
	nextDue int64
}

// due is the watermark at which a cell next needs attention: its end while it
// has an unemitted result, its end plus the allowed lateness (when it is purged)
// afterwards.
func (w *Windower[K, V, A]) due(c *cell[A]) int64 {
	if !c.fired || c.dirty {
		return c.w.End
	}
	return c.w.End + w.lateness()
}

func (w *Windower[K, V, A]) touch(c *cell[A]) {
	if d := w.due(c); d < w.nextDue {
		w.nextDue = d
	}
}

// NewWindower creates a windower. It panics on a configuration that can never
// work (no assigner, missing Init or Add, session windows without Merge).
func NewWindower[K comparable, V, A any](cfg WindowConfig, agg Aggregator[V, A]) *Windower[K, V, A] {
	if cfg.Assigner == nil || agg.Init == nil || agg.Add == nil {
		panic("streams: a window assigner and an aggregator with Init and Add are required")
	}
	if cfg.Assigner.Merging() && agg.Merge == nil {
		panic("streams: session windows need an aggregator with Merge")
	}
	return &Windower[K, V, A]{cfg: cfg, agg: agg, wm: math.MinInt64, nextDue: math.MaxInt64, cells: map[ckey[K]]*cell[A]{}, byKey: map[K][]*cell[A]{}}
}

func (w *Windower[K, V, A]) lateness() int64 { return w.cfg.AllowedLateness.Milliseconds() }

func (w *Windower[K, V, A]) expired(win Window) bool {
	return w.wm != math.MinInt64 && win.End+w.lateness() <= w.wm
}

// Add folds an event into its windows. It returns false when the event is too
// late: every window it belongs to was already closed (its end plus the allowed
// lateness is not after the watermark). Such an event changes nothing.
func (w *Windower[K, V, A]) Add(key K, v V, ts int64) bool {
	wins := w.cfg.Assigner.Assign(ts)
	live := false
	for _, win := range wins {
		if !w.expired(win) {
			live = true
		}
	}
	if !live {
		w.late++
		return false
	}
	if w.cfg.Assigner.Merging() {
		w.addSession(key, v, wins[0])
		return true
	}
	for _, win := range wins {
		if w.expired(win) {
			continue
		}
		ck := ckey[K]{key, win.Start, win.End}
		c := w.cells[ck]
		if c == nil {
			c = &cell[A]{w: win, acc: w.agg.Init()}
			w.cells[ck] = c
		}
		c.acc = w.agg.Add(c.acc, v)
		c.n++
		if c.fired {
			c.dirty = true
		}
		w.touch(c)
	}
	return true
}

func (w *Windower[K, V, A]) addSession(key K, v V, win Window) {
	cs := w.byKey[key]
	merged := &cell[A]{w: win, acc: w.agg.Add(w.agg.Init(), v), n: 1}
	keep := cs[:0:0]
	for _, c := range cs {
		if c.w.End >= merged.w.Start && c.w.Start <= merged.w.End {
			if c.w.Start < merged.w.Start {
				merged.w.Start = c.w.Start
			}
			if c.w.End > merged.w.End {
				merged.w.End = c.w.End
			}
			merged.acc = w.agg.Merge(c.acc, merged.acc)
			merged.n += c.n
			if c.fired {
				merged.fired, merged.dirty = true, true
			}
			delete(w.cells, ckey[K]{key, c.w.Start, c.w.End})
			continue
		}
		keep = append(keep, c)
	}
	keep = append(keep, merged)
	sort.Slice(keep, func(i, j int) bool { return keep[i].w.Start < keep[j].w.Start })
	w.byKey[key] = keep
	w.cells[ckey[K]{key, merged.w.Start, merged.w.End}] = merged
	w.touch(merged)
}

// Watermark is the last watermark passed to Advance (math.MinInt64 before any).
func (w *Windower[K, V, A]) Watermark() int64 { return w.wm }

// LateCount is the number of events rejected as late.
func (w *Windower[K, V, A]) LateCount() int64 { return w.late }

// Open is the number of windows holding state.
func (w *Windower[K, V, A]) Open() int { return len(w.cells) }

// Advance moves the watermark forward (a lower value is ignored) and returns the
// windows that closed or changed: every window whose end is not after the
// watermark and that was not emitted yet, plus refinements of emitted windows
// that late events updated. Windows past their allowed lateness are dropped.
// The result is ordered by window end, start, then key.
func (w *Windower[K, V, A]) Advance(wm int64) []Output[K, A] {
	if wm > w.wm {
		w.wm = wm
	}
	if w.wm < w.nextDue {
		return nil
	}
	w.nextDue = math.MaxInt64
	var out []Output[K, A]
	for ck, c := range w.cells {
		if c.w.End <= w.wm && (!c.fired || c.dirty) {
			out = append(out, Output[K, A]{Key: ck.k, Window: c.w, Value: c.acc, Count: c.n, Refinement: c.fired})
			c.fired, c.dirty = true, false
		}
		if c.w.End+w.lateness() <= w.wm {
			delete(w.cells, ck)
			if w.cfg.Assigner.Merging() {
				w.dropSession(ck.k, c)
			}
			continue
		}
		w.touch(c)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Window.End != b.Window.End {
			return a.Window.End < b.Window.End
		}
		if a.Window.Start != b.Window.Start {
			return a.Window.Start < b.Window.Start
		}
		return fmt.Sprint(a.Key) < fmt.Sprint(b.Key)
	})
	return out
}

func (w *Windower[K, V, A]) dropSession(k K, c *cell[A]) {
	cs := w.byKey[k]
	for i := range cs {
		if cs[i] == c {
			cs = append(cs[:i], cs[i+1:]...)
			break
		}
	}
	if len(cs) == 0 {
		delete(w.byKey, k)
	} else {
		w.byKey[k] = cs
	}
}

// Drain closes every window, as at the end of a bounded stream, and returns the
// results Advance(MaxInt64) would.
func (w *Windower[K, V, A]) Drain() []Output[K, A] { return w.Advance(math.MaxInt64) }

type snapCell[K, A any] struct {
	Key   K     `json:"key"`
	Start int64 `json:"start"`
	End   int64 `json:"end"`
	Acc   A     `json:"acc"`
	N     int64 `json:"n"`
	Fired bool  `json:"fired"`
	Dirty bool  `json:"dirty"`
}

type snapshot[K, A any] struct {
	WM    int64            `json:"wm"`
	Late  int64            `json:"late"`
	Cells []snapCell[K, A] `json:"cells"`
}

// Snapshot serialises the state with encoding/json, so K and A must be JSON
// encodable. The output is deterministic.
func (w *Windower[K, V, A]) Snapshot() ([]byte, error) {
	s := snapshot[K, A]{WM: w.wm, Late: w.late}
	for ck, c := range w.cells {
		s.Cells = append(s.Cells, snapCell[K, A]{ck.k, c.w.Start, c.w.End, c.acc, c.n, c.fired, c.dirty})
	}
	sort.Slice(s.Cells, func(i, j int) bool {
		a, b := s.Cells[i], s.Cells[j]
		if a.Start != b.Start {
			return a.Start < b.Start
		}
		if a.End != b.End {
			return a.End < b.End
		}
		return fmt.Sprint(a.Key) < fmt.Sprint(b.Key)
	})
	return json.Marshal(s)
}

// Restore replaces the state with a snapshot.
func (w *Windower[K, V, A]) Restore(b []byte) error {
	var s snapshot[K, A]
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("streams: restoring window state: %w", err)
	}
	w.wm, w.late = s.WM, s.Late
	w.cells = map[ckey[K]]*cell[A]{}
	w.byKey = map[K][]*cell[A]{}
	for _, sc := range s.Cells {
		c := &cell[A]{w: Window{sc.Start, sc.End}, acc: sc.Acc, n: sc.N, fired: sc.Fired, dirty: sc.Dirty}
		w.cells[ckey[K]{sc.Key, sc.Start, sc.End}] = c
		if w.cfg.Assigner.Merging() {
			w.byKey[sc.Key] = append(w.byKey[sc.Key], c)
		}
	}
	w.nextDue = math.MinInt64 // recomputed by the first Advance
	for k := range w.byKey {
		cs := w.byKey[k]
		sort.Slice(cs, func(i, j int) bool { return cs[i].w.Start < cs[j].w.Start })
	}
	return nil
}
