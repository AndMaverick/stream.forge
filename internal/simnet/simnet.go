// Package simnet is a deterministic discrete-event network and clock used by the
// cluster simulator. All behaviour (delivery order, delay, loss, duplication,
// partitions) is a function of the seed and the sequence of calls, so a failing
// run is reproduced by its seed.
package simnet

import (
	"container/heap"
	"math/rand"
	"sort"
)

// NodeID identifies an endpoint.
type NodeID = int32

type event struct {
	at  int64
	seq uint64
	fn  func()
}

type eventHeap []event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(event)) }
func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	*h = old[:n-1]
	return e
}

// Stats counts network activity.
type Stats struct {
	Sent, Delivered, Dropped, Duplicated, Blocked int
}

// Net is the simulated network and virtual clock. Times are milliseconds.
type Net struct {
	rng      *rand.Rand
	now      int64
	seq      uint64
	q        eventHeap
	handlers map[NodeID]func(from NodeID, payload []byte)

	DropRate  float64
	DupRate   float64
	MinDelay  int64
	MaxDelay  int64
	blocked   map[[2]NodeID]bool
	down      map[NodeID]bool
	Stats     Stats
	Corrupter float64 // probability that a delivered payload has one byte flipped
}

// New returns a network with 1..5 ms latency and no faults.
func New(seed int64) *Net {
	return &Net{
		rng:      rand.New(rand.NewSource(seed)),
		handlers: map[NodeID]func(NodeID, []byte){},
		blocked:  map[[2]NodeID]bool{},
		down:     map[NodeID]bool{},
		MinDelay: 1, MaxDelay: 5,
	}
}

// Rand exposes the network's random source for fault schedulers.
func (n *Net) Rand() *rand.Rand { return n.rng }

// Now is the virtual time in milliseconds.
func (n *Net) Now() int64 { return n.now }

// Register sets the receive handler of a node.
func (n *Net) Register(id NodeID, h func(from NodeID, payload []byte)) { n.handlers[id] = h }

// SetDown marks a node as crashed: messages to it are discarded on arrival.
func (n *Net) SetDown(id NodeID, down bool) { n.down[id] = down }

// IsDown reports whether the node is marked down.
func (n *Net) IsDown(id NodeID) bool { return n.down[id] }

// Block cuts (or restores) the directed link from a to b.
func (n *Net) Block(a, b NodeID, blocked bool) {
	if blocked {
		n.blocked[[2]NodeID{a, b}] = true
	} else {
		delete(n.blocked, [2]NodeID{a, b})
	}
}

// Partition isolates the groups from each other; links inside a group stay up.
func (n *Net) Partition(ids []NodeID, groups ...[]NodeID) {
	n.Heal()
	g := map[NodeID]int{}
	for i, grp := range groups {
		for _, id := range grp {
			g[id] = i + 1
		}
	}
	for _, a := range ids {
		for _, b := range ids {
			if a != b && g[a] != g[b] {
				n.blocked[[2]NodeID{a, b}] = true
			}
		}
	}
}

// Heal removes every partition.
func (n *Net) Heal() { n.blocked = map[[2]NodeID]bool{} }

// Partitioned reports whether any link is blocked.
func (n *Net) Partitioned() bool { return len(n.blocked) > 0 }

func (n *Net) schedule(delay int64, fn func()) {
	n.seq++
	heap.Push(&n.q, event{at: n.now + delay, seq: n.seq, fn: fn})
}

// After runs fn after delay virtual milliseconds.
func (n *Net) After(delay int64, fn func()) {
	if delay < 0 {
		delay = 0
	}
	n.schedule(delay, fn)
}

// Send transmits payload from one node to another subject to the configured
// faults. The payload is copied.
func (n *Net) Send(from, to NodeID, payload []byte) {
	n.Stats.Sent++
	if n.blocked[[2]NodeID{from, to}] {
		n.Stats.Blocked++
		return
	}
	if n.rng.Float64() < n.DropRate {
		n.Stats.Dropped++
		return
	}
	copies := 1
	if n.rng.Float64() < n.DupRate {
		copies = 2
		n.Stats.Duplicated++
	}
	for i := 0; i < copies; i++ {
		buf := append([]byte(nil), payload...)
		if len(buf) > 0 && n.rng.Float64() < n.Corrupter {
			buf[n.rng.Intn(len(buf))] ^= byte(1 + n.rng.Intn(255))
		}
		d := n.MinDelay
		if n.MaxDelay > n.MinDelay {
			d += n.rng.Int63n(n.MaxDelay - n.MinDelay + 1)
		}
		n.schedule(d, func() {
			if n.down[to] || n.blocked[[2]NodeID{from, to}] {
				n.Stats.Dropped++
				return
			}
			if h := n.handlers[to]; h != nil {
				n.Stats.Delivered++
				h(from, buf)
			}
		})
	}
}

// Step runs the next event and advances the clock. It returns false when idle.
func (n *Net) Step() bool {
	if len(n.q) == 0 {
		return false
	}
	e := heap.Pop(&n.q).(event)
	if e.at > n.now {
		n.now = e.at
	}
	e.fn()
	return true
}

// RunFor processes events for d virtual milliseconds.
func (n *Net) RunFor(d int64) { n.RunUntil(n.now + d) }

// RunUntil processes events up to and including time t and sets the clock to t.
func (n *Net) RunUntil(t int64) {
	for len(n.q) > 0 && n.q[0].at <= t {
		n.Step()
	}
	if n.now < t {
		n.now = t
	}
}

// Pending is the number of queued events.
func (n *Net) Pending() int { return len(n.q) }

// SortedIDs returns the registered node ids in ascending order.
func (n *Net) SortedIDs() []NodeID {
	ids := make([]NodeID, 0, len(n.handlers))
	for id := range n.handlers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
