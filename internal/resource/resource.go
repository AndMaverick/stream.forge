// Package resource holds the building blocks of overload protection: a memory
// accountant, a token bucket rate limiter, a bounded queue and the load shedding
// policy used by the broker.
package resource

import (
	"errors"
	"sync"
)

// ErrFull is returned when a bounded structure rejects an item.
var ErrFull = errors.New("resource: full")

// Accountant tracks reserved bytes against a hard limit.
type Accountant struct {
	mu    sync.Mutex
	limit int64
	used  int64
	peak  int64
}

// NewAccountant returns an accountant with the given limit (<=0 means unlimited).
func NewAccountant(limit int64) *Accountant { return &Accountant{limit: limit} }

// Reserve claims n bytes and reports whether they fit.
func (a *Accountant) Reserve(n int64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.limit > 0 && a.used+n > a.limit {
		return false
	}
	a.used += n
	if a.used > a.peak {
		a.peak = a.used
	}
	return true
}

// Release returns n bytes.
func (a *Accountant) Release(n int64) {
	a.mu.Lock()
	a.used -= n
	if a.used < 0 {
		a.used = 0
	}
	a.mu.Unlock()
}

// Used returns the currently reserved bytes.
func (a *Accountant) Used() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.used
}

// Peak returns the highest reservation level seen.
func (a *Accountant) Peak() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.peak
}

// Limit returns the configured limit.
func (a *Accountant) Limit() int64 { return a.limit }

// Fraction is used/limit, or 0 when unlimited.
func (a *Accountant) Fraction() float64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.limit <= 0 {
		return 0
	}
	return float64(a.used) / float64(a.limit)
}

// Bucket is a token bucket driven by an explicit clock (milliseconds) so that
// it behaves identically under the simulator.
type Bucket struct {
	mu     sync.Mutex
	rate   float64 // tokens per second; <=0 disables limiting
	burst  float64
	tokens float64
	last   int64
}

// NewBucket creates a bucket that starts full.
func NewBucket(ratePerSec, burst float64) *Bucket {
	return &Bucket{rate: ratePerSec, burst: burst, tokens: burst, last: -1}
}

// Allow takes n tokens at time nowMs if available.
func (b *Bucket) Allow(nowMs int64, n float64) bool {
	if b == nil || b.rate <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.last >= 0 && nowMs > b.last {
		b.tokens += float64(nowMs-b.last) / 1000 * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
	}
	b.last = nowMs
	if b.tokens < n {
		return false
	}
	b.tokens -= n
	return true
}

// WaitMs returns how long until n tokens will be available (0 if now).
func (b *Bucket) WaitMs(nowMs int64, n float64) int64 {
	if b == nil || b.rate <= 0 {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	have := b.tokens
	if b.last >= 0 && nowMs > b.last {
		have += float64(nowMs-b.last) / 1000 * b.rate
		if have > b.burst {
			have = b.burst
		}
	}
	if have >= n {
		return 0
	}
	return int64((n-have)/b.rate*1000) + 1
}

// Queue is a bounded FIFO limited by item count and total bytes.
type Queue[T any] struct {
	mu       sync.Mutex
	items    []T
	sizes    []int64
	head     int
	maxItems int
	maxBytes int64
	bytes    int64
	dropped  uint64
}

// NewQueue returns a queue; a zero limit means unbounded in that dimension.
func NewQueue[T any](maxItems int, maxBytes int64) *Queue[T] {
	return &Queue[T]{maxItems: maxItems, maxBytes: maxBytes}
}

// Push appends item, returning ErrFull when a bound would be exceeded. A single
// item larger than maxBytes is accepted into an empty queue so it cannot wedge.
func (q *Queue[T]) Push(item T, size int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := len(q.items) - q.head
	if q.maxItems > 0 && n >= q.maxItems || q.maxBytes > 0 && n > 0 && q.bytes+size > q.maxBytes {
		q.dropped++
		return ErrFull
	}
	q.items = append(q.items, item)
	q.sizes = append(q.sizes, size)
	q.bytes += size
	return nil
}

// Pop removes the oldest item.
func (q *Queue[T]) Pop() (T, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var zero T
	if q.head >= len(q.items) {
		return zero, false
	}
	it := q.items[q.head]
	q.items[q.head] = zero
	q.bytes -= q.sizes[q.head]
	q.head++
	if q.head > 64 && q.head*2 >= len(q.items) {
		q.items = append([]T(nil), q.items[q.head:]...)
		q.sizes = append([]int64(nil), q.sizes[q.head:]...)
		q.head = 0
	}
	return it, true
}

func (q *Queue[T]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items) - q.head
}

func (q *Queue[T]) Bytes() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}

// Rejected is how many pushes were refused.
func (q *Queue[T]) Rejected() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dropped
}

// Priority classifies a request for load shedding.
type Priority int

const (
	// BestEffort traffic (produce with acks=0) is shed first.
	BestEffort Priority = iota
	// Guaranteed traffic is only rejected when the hard limit is reached.
	Guaranteed
)

// Shedder decides whether to admit a request given memory pressure.
type Shedder struct {
	// SoftFraction is the usage fraction above which BestEffort requests are shed.
	SoftFraction float64
}

// Admit reports whether a request of the given priority should be accepted when
// the accountant is at the given usage fraction.
func (s Shedder) Admit(p Priority, fraction float64) bool {
	soft := s.SoftFraction
	if soft <= 0 {
		soft = 0.8
	}
	if p == BestEffort && fraction >= soft {
		return false
	}
	return fraction < 1
}
