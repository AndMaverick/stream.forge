package sim

import (
	"fmt"
	"hash"
	"hash/fnv"
	"math/rand"
	"sort"

	"streamforge/internal/cluster"
	"streamforge/internal/record"
)

// World couples a simulated cluster with simulated clients, a ledger of what
// the clients attempted and were acknowledged, and the invariant checker. All
// randomness derives from the cluster seed, so a World run is reproducible.
type World struct {
	C   *Cluster
	Rng *rand.Rand
	Chk *Checker

	Producers []*Producer
	Readers   []*Reader
	Consumers []*GroupConsumer
	Nem       *Nemesis

	// Attempted maps every value ever handed to a producer to its owner.
	Attempted map[string]string
	// Acked lists acknowledgements of acks=all produce requests.
	Acked []AckRec

	trace  hash.Hash64
	Events int
}

// AckRec is one acknowledged (committed) produce batch.
type AckRec struct {
	Producer string
	Idem     bool
	Topic    string
	Part     int32
	Base     int64
	Vals     []string
	Dup      bool
}

// NewWorld builds a cluster of n brokers with a checker attached. The checker
// observes metadata application on every broker.
func NewWorld(seed int64, n int, cfg cluster.Config) *World {
	w := &World{Attempted: map[string]string{}, trace: fnv.New64a()}
	w.Chk = newChecker(w)
	cfg.OnMetaApply = w.Chk.onMetaApply
	w.C = NewCluster(seed, n, cfg)
	w.Rng = rand.New(rand.NewSource(seed ^ 0x77aa11))
	w.Chk.attach()
	return w
}

// Trace folds an event into the run digest used by the determinism test.
func (w *World) Trace(format string, a ...any) {
	w.Events++
	fmt.Fprintf(w.trace, "%d "+format+"\n", append([]any{w.C.Net.Now()}, a...)...)
}

// Digest identifies the run: equal seeds must give equal digests.
func (w *World) Digest() uint64 { return w.trace.Sum64() }

func (w *World) now() int64 { return w.C.Net.Now() }

// pick returns hint when it names a broker, otherwise a random broker.
func (w *World) pick(hint int32) int32 {
	if hint > 0 {
		if _, ok := w.C.Nodes[hint]; ok {
			return hint
		}
	}
	return w.C.IDs[w.Rng.Intn(len(w.C.IDs))]
}

// Every schedules fn every period virtual milliseconds.
func (w *World) Every(period int64, fn func()) {
	var tick func()
	tick = func() {
		fn()
		w.C.Net.After(period, tick)
	}
	w.C.Net.After(period, tick)
}

// ---- producer ----

type pbatch struct {
	raw      []byte
	vals     []string
	attempts int
	inflight bool
	sentAt   int64
}

// Producer is a simulated producer client that keeps one batch in flight and
// retries it until acknowledged. With Idem it holds a producer id and
// sequence numbers, so retries must not duplicate records.
type Producer struct {
	w         *World
	ID        string
	Topic     string
	Part      int32
	Idem      bool
	Acks      cluster.Acks
	BatchSize int
	Limit     int // total records to produce
	Period    int64
	TimeoutMs int64
	Codec     record.Codec

	pid      int64
	seq      int32
	next     int
	hint     int32
	cur      *pbatch
	pidBusy  bool
	pidSent  int64
	nextAt   int64
	Paused   bool
	Produced int // records acknowledged
	Retries  int
	OOO      int
}

// NewProducer registers and starts a producer.
func (w *World) NewProducer(id, topic string, part int32, idem bool, acks cluster.Acks, limit int) *Producer {
	p := &Producer{w: w, ID: id, Topic: topic, Part: part, Idem: idem, Acks: acks, BatchSize: 3, Limit: limit,
		Period: 40, TimeoutMs: 900, Codec: record.Flate}
	w.Producers = append(w.Producers, p)
	w.Every(40, p.tick)
	return p
}

// Done reports whether every record has been acknowledged.
func (p *Producer) Done() bool { return p.cur == nil && p.next >= p.Limit }

func (p *Producer) build() *pbatch {
	n := p.BatchSize
	if p.next+n > p.Limit {
		n = p.Limit - p.next
	}
	recs := make([]record.Record, n)
	vals := make([]string, n)
	for i := range recs {
		v := fmt.Sprintf("%s/%06d", p.ID, p.next+i)
		vals[i] = v
		recs[i] = record.Record{Timestamp: p.w.now(), Key: []byte(p.ID), Value: []byte(v)}
		p.w.Attempted[v] = p.ID
	}
	b := record.NewBatch(recs, p.Codec)
	if p.Idem {
		b.ProducerID, b.BaseSeq = p.pid, p.seq
	}
	raw, err := record.Encode(b)
	if err != nil {
		panic(err)
	}
	p.next += n
	return &pbatch{raw: raw, vals: vals}
}

func (p *Producer) tick() {
	w := p.w
	if p.Paused || p.Done() {
		return
	}
	if p.cur == nil && w.now() < p.nextAt {
		return
	}
	if p.Idem && p.pid == 0 {
		p.allocPID()
		return
	}
	if p.cur == nil {
		p.cur = p.build()
	}
	if p.cur.inflight && w.now()-p.cur.sentAt > p.TimeoutMs {
		p.cur.inflight = false
		p.hint = 0
	}
	if !p.cur.inflight {
		p.send()
	}
}

func (p *Producer) allocPID() {
	w := p.w
	if p.pidBusy && w.now()-p.pidSent < p.TimeoutMs {
		return
	}
	p.pidBusy, p.pidSent = true, w.now()
	w.C.RPC(w.pick(p.hint), func(b *cluster.Broker, reply func(func())) {
		b.AllocProducerID(func(r cluster.PIDResp) {
			reply(func() {
				if r.Err == cluster.ErrNone && p.pid == 0 {
					p.pid = r.ProducerID
					w.Trace("pid %s=%d", p.ID, p.pid)
				} else if r.Err != cluster.ErrNone && r.Controller > 0 {
					p.hint = r.Controller
				}
				p.pidBusy = false
			})
		})
	})
}

func (p *Producer) send() {
	w := p.w
	b := p.cur
	b.attempts++
	if b.attempts > 1 {
		p.Retries++
	}
	b.inflight, b.sentAt = true, w.now()
	cur := b
	to := w.pick(p.hint)
	req := cluster.ProduceReq{Topic: p.Topic, Partition: p.Part, Batch: append([]byte(nil), b.raw...), Acks: p.Acks, ClientID: p.ID}
	w.C.RPC(to, func(br *cluster.Broker, reply func(func())) {
		br.Produce(req, func(r cluster.ProduceResp) {
			reply(func() { p.onResp(cur, r) })
		})
	})
}

func (p *Producer) onResp(b *pbatch, r cluster.ProduceResp) {
	w := p.w
	if p.cur != b {
		// A late reply for a batch that was already acknowledged.
		return
	}
	switch {
	case r.Err == cluster.ErrNone && p.Acks == cluster.AcksAll:
		w.Acked = append(w.Acked, AckRec{Producer: p.ID, Idem: p.Idem, Topic: p.Topic, Part: p.Part, Base: r.BaseOffset,
			Vals: b.vals, Dup: r.Duplicate})
		w.Trace("ack %s %d %d dup=%v", p.ID, r.BaseOffset, len(b.vals), r.Duplicate)
		p.Produced += len(b.vals)
		p.seq += int32(len(b.vals))
		p.cur = nil
		p.nextAt = w.now() + p.Period
	case r.Err == cluster.ErrNone:
		// acks=none/leader: no durability promise, the producer moves on.
		p.Produced += len(b.vals)
		p.seq += int32(len(b.vals))
		p.cur = nil
	case r.Err == cluster.ErrOutOfOrderSequence:
		p.OOO++
		w.Chk.fail("producer %s received out-of-order-sequence for seq %d", p.ID, p.seq)
		p.cur = nil
	case r.Err == cluster.ErrMessageTooLarge || r.Err == cluster.ErrInvalidRequest:
		w.Chk.fail("producer %s: unexpected non-retriable error %v", p.ID, r.Err)
		p.cur = nil
	default:
		b.inflight = false
		if r.Leader > 0 {
			p.hint = r.Leader
		} else {
			p.hint = 0
		}
	}
}

// ---- standalone reader ----

// Reader polls one partition from offset 0 and records what it saw.
type Reader struct {
	w     *World
	ID    string
	Topic string
	Part  int32
	Off   int64
	Seen  map[int64]string
	hint  int32
	busy  bool
	sent  int64

	HWRegress int
	maxHW     int64
	Gaps      int
}

// NewReader starts a polling reader.
func (w *World) NewReader(id, topic string, part int32) *Reader {
	r := &Reader{w: w, ID: id, Topic: topic, Part: part, Seen: map[int64]string{}}
	w.Readers = append(w.Readers, r)
	w.Every(60, r.tick)
	return r
}

func (r *Reader) tick() {
	w := r.w
	if r.busy && w.now()-r.sent < 800 {
		return
	}
	r.busy, r.sent = true, w.now()
	to := w.pick(r.hint)
	req := cluster.FetchReq{Topic: r.Topic, Partition: r.Part, Offset: r.Off, MaxBytes: 16 << 10, ClientID: r.ID}
	w.C.RPC(to, func(b *cluster.Broker, reply func(func())) {
		b.Fetch(req, func(resp cluster.FetchResp) { reply(func() { r.onResp(req.Offset, resp) }) })
	})
}

func (r *Reader) onResp(asked int64, resp cluster.FetchResp) {
	w := r.w
	r.busy = false
	if asked != r.Off {
		return
	}
	switch resp.Err {
	case cluster.ErrNone:
	case cluster.ErrOffsetOutOfRange:
		w.Chk.fail("reader %s: offset %d out of range (start %d) with no retention configured", r.ID, asked, resp.StartOffset)
		return
	default:
		r.hint = resp.Leader
		return
	}
	r.hint = resp.Leader
	if resp.HighWater < r.maxHW {
		r.HWRegress++
	} else {
		r.maxHW = resp.HighWater
	}
	data := resp.Batches
	for len(data) > 0 {
		b, n, err := record.Decode(data)
		if err != nil {
			w.Chk.fail("reader %s: fetch returned undecodable data at offset %d: %v", r.ID, r.Off, err)
			return
		}
		data = data[n:]
		for _, rec := range b.Records {
			if rec.Offset < r.Off {
				continue
			}
			if rec.Offset != r.Off {
				r.Gaps++
				w.Chk.fail("reader %s: offset gap, expected %d got %d", r.ID, r.Off, rec.Offset)
				r.Off = rec.Offset
			}
			v := string(rec.Value)
			if old, ok := r.Seen[rec.Offset]; ok && old != v {
				w.Chk.fail("reader %s: offset %d changed from %q to %q", r.ID, rec.Offset, old, v)
			}
			r.Seen[rec.Offset] = v
			r.Off = rec.Offset + 1
		}
	}
	w.Trace("read %s %d", r.ID, r.Off)
}

// ---- group consumer ----

// Delivery is one processing of one record by a group member.
type Delivery struct {
	Member     string
	Generation int32
	TP         cluster.TP
	Offset     int64
	Value      string
}

// GroupConsumer joins a consumer group, processes its assigned partitions in
// offset order and commits after processing (at-least-once).
type GroupConsumer struct {
	w         *World
	Name      string
	Group     string
	Topics    []string
	SessionMs int64
	Assignor  string

	Member     string
	Generation int32
	Assigned   []cluster.TP
	pos        map[cluster.TP]int64 // next offset to process
	havePos    map[cluster.TP]bool
	Dead       bool
	Paused     bool // slow or frozen consumer: stops polling and heartbeating
	hint       int32
	joinBusy   bool
	joinSent   int64
	fetchBusy  map[cluster.TP]int64
	posBusy    map[cluster.TP]int64
	commitBusy int64
	lastHB     int64
	needJoin   bool

	Commits, Fenced int
}

// NewGroupConsumer starts a member that joins immediately.
func (w *World) NewGroupConsumer(name, group string, topics []string, sessionMs int64, assignor string) *GroupConsumer {
	g := &GroupConsumer{w: w, Name: name, Group: group, Topics: topics, SessionMs: sessionMs, Assignor: assignor,
		pos: map[cluster.TP]int64{}, havePos: map[cluster.TP]bool{}, fetchBusy: map[cluster.TP]int64{}, posBusy: map[cluster.TP]int64{}, needJoin: true}
	w.Consumers = append(w.Consumers, g)
	w.Every(50, g.tick)
	return g
}

// Kill stops the consumer without leaving the group (process death).
func (g *GroupConsumer) Kill() { g.Dead = true }

func (g *GroupConsumer) active() bool { return !g.Dead && !g.Paused }

func (g *GroupConsumer) tick() {
	w := g.w
	if !g.active() {
		return
	}
	if g.needJoin {
		if g.joinBusy && w.now()-g.joinSent < 800 {
			return
		}
		g.joinBusy, g.joinSent = true, w.now()
		req := cluster.JoinGroupReq{Group: g.Group, Member: g.Member, Topics: g.Topics, SessionMs: g.SessionMs, Assignor: g.Assignor}
		w.C.RPC(w.pick(g.hint), func(b *cluster.Broker, reply func(func())) {
			b.JoinGroup(req, func(r cluster.JoinGroupResp) { reply(func() { g.onJoin(r) }) })
		})
		return
	}
	if w.now()-g.lastHB >= g.SessionMs/4 {
		g.lastHB = w.now()
		gen := g.Generation
		w.C.RPC(w.pick(g.hint), func(b *cluster.Broker, reply func(func())) {
			r := b.Heartbeat(g.Group, g.Member, gen)
			reply(func() { g.onHeartbeat(gen, r) })
		})
	}
	for _, tp := range g.Assigned {
		g.work(tp)
	}
}

func (g *GroupConsumer) onJoin(r cluster.JoinGroupResp) {
	g.joinBusy = false
	if r.Err != cluster.ErrNone {
		g.hint = r.Controller
		return
	}
	if g.Dead || g.Paused {
		return
	}
	g.hint = r.Controller
	g.Member, g.Generation, g.Assigned = r.Member, r.Generation, r.Assignment
	g.needJoin = false
	g.pos = map[cluster.TP]int64{}
	g.havePos = map[cluster.TP]bool{}
	g.fetchBusy = map[cluster.TP]int64{}
	g.posBusy = map[cluster.TP]int64{}
	g.lastHB = g.w.now()
	g.w.Chk.noteAssignment(g.Group, g.Member, g.Generation, g.Assigned)
	g.w.Trace("join %s gen=%d n=%d", g.Name, g.Generation, len(g.Assigned))
}

func (g *GroupConsumer) onHeartbeat(gen int32, r cluster.GroupResp) {
	switch r.Err {
	case cluster.ErrNone:
		g.hint = r.Controller
	case cluster.ErrIllegalGeneration, cluster.ErrUnknownMember:
		if gen == g.Generation {
			g.needJoin = true
			if r.Err == cluster.ErrUnknownMember {
				g.Member = ""
			}
		}
	default:
		g.hint = r.Controller
	}
}

func (g *GroupConsumer) work(tp cluster.TP) {
	w := g.w
	if !g.havePos[tp] {
		if t, busy := g.posBusy[tp]; busy && w.now()-t < 800 {
			return
		}
		g.posBusy[tp] = w.now()
		gen := g.Generation
		w.C.RPC(w.pick(g.hint), func(b *cluster.Broker, reply func(func())) {
			r := b.FetchOffsets(g.Group, []cluster.TP{tp})
			reply(func() {
				delete(g.posBusy, tp)
				if r.Err != cluster.ErrNone || gen != g.Generation {
					g.hint = r.Controller
					return
				}
				off := r.Offsets[tp]
				if off < 0 {
					off = 0
				}
				g.pos[tp], g.havePos[tp] = off, true
			})
		})
		return
	}
	if t, busy := g.fetchBusy[tp]; busy && w.now()-t < 800 {
		return
	}
	g.fetchBusy[tp] = w.now()
	gen := g.Generation
	off := g.pos[tp]
	req := cluster.FetchReq{Topic: tp.Topic, Partition: tp.Partition, Offset: off, MaxBytes: 8 << 10, ClientID: g.Name}
	var to int32
	if t := g.w.C.leaderOf(tp); t > 0 && w.Rng.Intn(4) != 0 {
		to = t
	} else {
		to = w.pick(0)
	}
	w.C.RPC(to, func(b *cluster.Broker, reply func(func())) {
		b.Fetch(req, func(r cluster.FetchResp) { reply(func() { g.onFetch(tp, gen, off, r) }) })
	})
}

func (g *GroupConsumer) onFetch(tp cluster.TP, gen int32, off int64, r cluster.FetchResp) {
	w := g.w
	delete(g.fetchBusy, tp)
	if !g.active() || gen != g.Generation || g.pos[tp] != off || r.Err != cluster.ErrNone {
		return
	}
	data := r.Batches
	next := off
	for len(data) > 0 {
		b, n, err := record.Decode(data)
		if err != nil {
			w.Chk.fail("consumer %s: undecodable fetch data at %v offset %d: %v", g.Name, tp, off, err)
			return
		}
		data = data[n:]
		for _, rec := range b.Records {
			if rec.Offset < next {
				continue
			}
			if rec.Offset != next {
				w.Chk.fail("consumer %s: gap at %v: expected %d got %d", g.Name, tp, next, rec.Offset)
			}
			w.Chk.delivered(g.Group, Delivery{Member: g.Member, Generation: gen, TP: tp, Offset: rec.Offset, Value: string(rec.Value)})
			next = rec.Offset + 1
		}
	}
	if next == off {
		return
	}
	g.pos[tp] = next
	// Commit after processing.
	req := cluster.CommitReq{Group: g.Group, Member: g.Member, Generation: gen, Offsets: map[cluster.TP]int64{tp: next}}
	member := g.Member
	w.C.RPC(w.pick(g.hint), func(b *cluster.Broker, reply func(func())) {
		b.CommitOffsets(req, func(cr cluster.GroupResp) {
			reply(func() { g.onCommit(member, gen, tp, next, cr) })
		})
	})
}

func (g *GroupConsumer) onCommit(member string, gen int32, tp cluster.TP, next int64, r cluster.GroupResp) {
	w := g.w
	switch r.Err {
	case cluster.ErrNone:
		g.Commits++
		w.Chk.committed(g.Group, member, gen, tp, next)
	case cluster.ErrIllegalGeneration, cluster.ErrUnknownMember, cluster.ErrNotAssigned:
		g.Fenced++
		w.Trace("fenced %s %v", g.Name, r.Err)
		if gen == g.Generation && !g.Dead {
			g.needJoin = true
		}
	default:
		g.hint = r.Controller
		if gen == g.Generation {
			// Redo from the last committed position next round.
			g.havePos[tp] = false
		}
	}
}

// leaderOf returns the id of a live broker currently leading tp, or 0.
func (c *Cluster) leaderOf(tp cluster.TP) int32 {
	if nd := c.PartitionLeader(tp.Topic, tp.Partition); nd != nil {
		return nd.ID
	}
	return 0
}

// SortedStrings is a small helper for deterministic reports.
func SortedStrings(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
