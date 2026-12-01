package streams

import (
	"math"
	"sort"
	"sync"
	"time"

	"streamforge/client"
)

// NoTime marks an event whose time is unknown; it does not move the watermark.
const NoTime = math.MinInt64

// WatermarkTracker derives a watermark from observed event times. The watermark
// of a partition is its highest event time minus the out of orderness bound; the
// tracker's watermark is the minimum over partitions that are not idle, and it
// never moves backwards. A partition that has produced nothing holds the
// watermark back until it is idle: either marked by SetIdle, or silent for
// IdleAfter (wall clock) when that is set. Safe for concurrent use.
type WatermarkTracker struct {
	mu        sync.Mutex
	bound     int64
	idleAfter time.Duration
	parts     map[client.TP]*partWM
	wm        int64
}

type partWM struct {
	max      int64
	seen     time.Time
	idle     bool
	hasEvent bool
}

// NewWatermarkTracker creates a tracker. bound is the tolerated out of
// orderness; idleAfter of zero disables automatic idleness.
func NewWatermarkTracker(bound, idleAfter time.Duration) *WatermarkTracker {
	return &WatermarkTracker{bound: bound.Milliseconds(), idleAfter: idleAfter, parts: map[client.TP]*partWM{}, wm: math.MinInt64}
}

// Register makes a partition known without an event, so that it holds the
// watermark back until it delivers data or is marked idle.
func (t *WatermarkTracker) Register(tp client.TP, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.parts[tp]; !ok {
		t.parts[tp] = &partWM{max: math.MinInt64, seen: now}
	}
}

// Observe records an event time of a partition and wakes it from idleness.
func (t *WatermarkTracker) Observe(tp client.TP, ts int64, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.parts[tp]
	if p == nil {
		p = &partWM{max: math.MinInt64}
		t.parts[tp] = p
	}
	p.seen, p.idle = now, false
	if ts != NoTime {
		p.hasEvent = true
		if ts > p.max {
			p.max = ts
		}
	}
}

// SetIdle excludes (or includes again) a partition from the minimum.
func (t *WatermarkTracker) SetIdle(tp client.TP, idle bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p := t.parts[tp]; p != nil {
		p.idle = idle
	}
}

// Current returns the watermark at wall time now (NoTime before the first one).
func (t *WatermarkTracker) Current(now time.Time) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	min, any := int64(math.MaxInt64), false
	for _, p := range t.parts {
		idle := p.idle || (t.idleAfter > 0 && now.Sub(p.seen) >= t.idleAfter)
		if idle || !p.hasEvent {
			if !idle {
				return t.wm // a partition without data yet holds the watermark
			}
			continue
		}
		any = true
		if p.max < min {
			min = p.max
		}
	}
	if any {
		if w := min - t.bound; w > t.wm {
			t.wm = w
		}
	}
	return t.wm
}

// TrackerState is the serialisable state of a tracker.
type TrackerState struct {
	WM  int64            `json:"wm"`
	Max map[string]int64 `json:"max"`
}

// State captures the tracker for a checkpoint.
func (t *WatermarkTracker) State() TrackerState {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := TrackerState{WM: t.wm, Max: map[string]int64{}}
	for tp, p := range t.parts {
		if p.hasEvent {
			s.Max[tp.String()] = p.max
		}
	}
	return s
}

// Restore replaces the tracker's state. Partitions are re-registered by the
// caller with Register; their restored maxima apply immediately.
func (t *WatermarkTracker) Restore(s TrackerState, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.wm = s.WM
	t.parts = map[client.TP]*partWM{}
	names := make([]string, 0, len(s.Max))
	for n := range s.Max {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if tp, ok := parseTP(n); ok {
			t.parts[tp] = &partWM{max: s.Max[n], seen: now, hasEvent: true}
		}
	}
}
