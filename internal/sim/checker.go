package sim

import (
	"fmt"
	"hash/fnv"
	"sort"
	"strings"

	"streamforge/internal/cluster"
	"streamforge/internal/record"
	"streamforge/internal/seglog"
)

// Checker evaluates the global safety and delivery invariants of a World. It
// observes the metadata state machine on every broker as commands are applied,
// samples replica logs and Raft groups while the simulation runs, and checks
// the acknowledged-write ledger once the cluster has been quiesced.
//
// Safety invariants (checked continuously):
//   - Election safety: at most one leader per term in every Raft group.
//   - Committed-log agreement: brokers agree on the term of every committed index.
//   - Replica agreement: every replica's data log is byte-identical to every
//     other replica's wherever both hold the offset (logs hold committed data
//     only), with contiguous offsets and strictly increasing Raft indexes.
//   - Metadata determinism: every broker computes the same result and the same
//     state digest for every applied command index.
//   - Group validity: after every command each partition of a subscribed topic
//     is assigned to exactly one subscribing member; generations never decrease.
//   - Commit safety: an acknowledged offset commit never covers a record the
//     group has not processed.
//
// End state invariants (CheckFinal): durability and exact offset of every
// acknowledged write, no phantom records, no duplicates from idempotent
// producers, per-producer order, readers agree with the final log, group
// delivery is at least once, memory accounting returns to zero.
type Checker struct {
	w          *World
	Violations []string
	Counts     map[string]int

	metaHash  map[uint64]uint64
	metaState map[uint64]uint64
	lastGen   map[string]int32 // broker/group
	lastTerm  map[string]uint64
	lastIdx   map[int32]uint64

	canon   map[cluster.TP]map[int64]canonBatch
	checked map[replicaKey]int64

	leaders   map[string]map[uint64]int32
	raftTerms map[string]map[uint64]uint64
	rafted    map[string]raftCursor

	processed map[string]map[cluster.TP]map[int64]string
	contig    map[string]map[cluster.TP]int64
	assigned  map[string]map[cluster.TP]bool
	CommitOK  int
	// OnFail, when set, is called with each violation (debugging aid).
	OnFail func(string)
}

type replicaKey struct {
	broker int32
	tp     cluster.TP
}

type canonBatch struct {
	last int64
	sum  uint64
	raft uint64
	raw  []byte
}

type raftCursor struct {
	node interface{}
	next uint64
}

func newChecker(w *World) *Checker {
	return &Checker{w: w, Counts: map[string]int{}, metaHash: map[uint64]uint64{}, metaState: map[uint64]uint64{},
		lastGen: map[string]int32{}, lastTerm: map[string]uint64{}, lastIdx: map[int32]uint64{}, canon: map[cluster.TP]map[int64]canonBatch{},
		checked: map[replicaKey]int64{}, leaders: map[string]map[uint64]int32{}, raftTerms: map[string]map[uint64]uint64{},
		rafted: map[string]raftCursor{}, processed: map[string]map[cluster.TP]map[int64]string{},
		contig: map[string]map[cluster.TP]int64{}, assigned: map[string]map[cluster.TP]bool{}}
}

// attach schedules the periodic sampler.
func (k *Checker) attach() {
	k.w.Every(200, k.Sample)
}

func (k *Checker) fail(format string, a ...any) {
	if len(k.Violations) < 60 {
		k.Violations = append(k.Violations, fmt.Sprintf("t=%d seed=%d: ", k.w.now(), k.w.C.Seed)+fmt.Sprintf(format, a...))
	}
	k.Counts["violations"]++
	if k.OnFail != nil {
		k.OnFail(fmt.Sprintf(format, a...))
	}
}

// OK reports whether no invariant has been violated.
func (k *Checker) OK() bool { return len(k.Violations) == 0 }

// Report formats the violations.
func (k *Checker) Report() string { return strings.Join(k.Violations, "\n") }

func digest(parts ...string) uint64 {
	h := fnv.New64a()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return h.Sum64()
}

// ---- metadata state machine ----

func (k *Checker) onMetaApply(broker int32, index uint64, cmd *cluster.Command, res cluster.Result, st *cluster.Meta) {
	// A broker that restarted or reopened its metadata group replays from its
	// last snapshot, so its per-broker history legitimately starts over.
	if index <= k.lastIdx[broker] {
		prefix := fmt.Sprintf("%d/", broker)
		for key := range k.lastGen {
			if strings.HasPrefix(key, prefix) {
				delete(k.lastGen, key)
			}
		}
		for key := range k.lastTerm {
			if strings.HasPrefix(key, prefix) {
				delete(k.lastTerm, key)
			}
		}
	}
	k.lastIdx[broker] = index
	rd := fmt.Sprintf("%v|%s|%d|%v|%d|%v", res.Err, res.Member, res.Generation, res.Assignment, res.PID, res.Changed)
	h := digest(string(cmd.Marshal()), rd)
	if old, ok := k.metaHash[index]; ok && old != h {
		k.fail("metadata nondeterminism: command at index %d produced different results on broker %d", index, broker)
	}
	k.metaHash[index] = h
	if index%8 == 0 {
		raw, err := st.Snapshot()
		if err != nil {
			k.fail("metadata snapshot failed: %v", err)
		} else {
			sd := digest(string(raw))
			if old, ok := k.metaState[index]; ok && old != sd {
				k.fail("metadata state diverged at index %d on broker %d", index, broker)
			}
			k.metaState[index] = sd
		}
	}
	if cmd.Kind == cluster.CmdCommitOffsets && cmd.Generation >= 0 && res.Err == cluster.ErrNone {
		// Independent fencing oracle: an accepted generation-tagged commit must come
		// from a current member of the current generation for partitions it holds.
		g := st.Groups[cmd.Group]
		var mem *cluster.Member
		if g != nil {
			mem = g.Members[cmd.Member]
		}
		if g == nil || mem == nil || g.Generation != cmd.Generation {
			k.fail("fencing: commit by %s gen %d accepted by group %s but the group is at a different generation or lacks the member", cmd.Member, cmd.Generation, cmd.Group)
		} else {
			for tp := range cmd.Offsets {
				held := false
				for _, a := range mem.Assign {
					if a == tp {
						held = true
					}
				}
				if !held {
					k.fail("fencing: commit of %v accepted from %s which does not hold it", tp, cmd.Member)
				}
			}
		}
	}
	switch cmd.Kind {
	case cluster.CmdJoinGroup, cluster.CmdLeaveGroup, cluster.CmdCommitOffsets:
		k.checkGroup(broker, st, cmd.Group)
	case cluster.CmdCreateTopic:
		for g := range st.Groups {
			k.checkGroup(broker, st, g)
		}
	}
	for tn, t := range st.Topics {
		if cmd.Kind != cluster.CmdSetLeader || tn != cmd.Topic {
			continue
		}
		for i, p := range t.Parts {
			key := fmt.Sprintf("%d/%s/%d", broker, tn, i)
			if p.Term < k.lastTerm[key] {
				k.fail("partition %s/%d leader term went backwards on broker %d: %d -> %d", tn, i, broker, k.lastTerm[key], p.Term)
			}
			k.lastTerm[key] = p.Term
		}
	}
}

func (k *Checker) checkGroup(broker int32, st *cluster.Meta, name string) {
	g := st.Groups[name]
	if g == nil {
		return
	}
	key := fmt.Sprintf("%d/%s", broker, name)
	if g.Generation < k.lastGen[key] {
		k.fail("group %s generation went backwards on broker %d: %d -> %d", name, broker, k.lastGen[key], g.Generation)
	}
	k.lastGen[key] = g.Generation
	owner := map[cluster.TP]string{}
	ids := make([]string, 0, len(g.Members))
	for id := range g.Members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		m := g.Members[id]
		for _, tp := range m.Assign {
			if prev, dup := owner[tp]; dup {
				k.fail("group %s: %v assigned to both %s and %s", name, tp, prev, id)
			}
			owner[tp] = id
			ok := false
			for _, t := range m.Topics {
				if t == tp.Topic {
					ok = true
				}
			}
			if !ok {
				k.fail("group %s: member %s holds %v without subscribing to the topic", name, id, tp)
			}
			if t := st.Topics[tp.Topic]; t == nil || int(tp.Partition) >= len(t.Parts) {
				k.fail("group %s: member %s holds nonexistent %v", name, id, tp)
			}
		}
	}
	// Coverage: every partition of a subscribed topic has an owner.
	subscribed := map[string]bool{}
	for _, m := range g.Members {
		for _, t := range m.Topics {
			subscribed[t] = true
		}
	}
	for t := range subscribed {
		if top := st.Topics[t]; top != nil {
			for i := range top.Parts {
				if _, ok := owner[cluster.TP{Topic: t, Partition: int32(i)}]; !ok {
					k.fail("group %s: %s/%d of a subscribed topic has no owner", name, t, i)
				}
			}
		}
	}
	// Balance for the assignors that promise it, when all members subscribe alike.
	if (g.Assignor == "sticky" || g.Assignor == "roundrobin") && len(g.Members) > 0 {
		same := true
		var first []string
		for _, id := range ids {
			if first == nil {
				first = g.Members[id].Topics
			} else if strings.Join(first, ",") != strings.Join(g.Members[id].Topics, ",") {
				same = false
			}
		}
		if same {
			lo, hi := 1<<30, 0
			for _, id := range ids {
				n := len(g.Members[id].Assign)
				if n < lo {
					lo = n
				}
				if n > hi {
					hi = n
				}
			}
			if hi-lo > 1 {
				k.fail("group %s (%s): unbalanced assignment, %d..%d partitions per member", name, g.Assignor, lo, hi)
			}
		}
	}
}

// ---- consumer ledger ----

func (k *Checker) noteAssignment(group, member string, gen int32, tps []cluster.TP) {}

func (k *Checker) delivered(group string, d Delivery) {
	pg := k.processed[group]
	if pg == nil {
		pg = map[cluster.TP]map[int64]string{}
		k.processed[group] = pg
	}
	m := pg[d.TP]
	if m == nil {
		m = map[int64]string{}
		pg[d.TP] = m
	}
	if old, ok := m[d.Offset]; ok && old != d.Value {
		k.fail("group %s: %v offset %d delivered as %q then %q", group, d.TP, d.Offset, old, d.Value)
	}
	m[d.Offset] = d.Value
	cg := k.contig[group]
	if cg == nil {
		cg = map[cluster.TP]int64{}
		k.contig[group] = cg
	}
	for {
		if _, ok := m[cg[d.TP]]; !ok {
			break
		}
		cg[d.TP]++
	}
}

func (k *Checker) committed(group, member string, gen int32, tp cluster.TP, off int64) {
	k.CommitOK++
	if off > k.contig[group][tp] {
		k.fail("group %s: commit of %v offset %d acknowledged but only [0,%d) was processed (member %s gen %d)",
			group, tp, off, k.contig[group][tp], member, gen)
	}
}

// ---- periodic sampling ----

// Sample inspects the live cluster for safety violations.
func (k *Checker) Sample() {
	k.sampleRaft()
	k.sampleLogs()
}

func (k *Checker) sampleRaft() {
	c := k.w.C
	for _, id := range c.IDs {
		nd := c.Nodes[id]
		if !nd.Alive {
			continue
		}
		for _, rv := range nd.B.RaftGroups() {
			n := rv.Node
			if n == nil {
				continue
			}
			if n.Role().String() == "leader" {
				m := k.leaders[rv.Group]
				if m == nil {
					m = map[uint64]int32{}
					k.leaders[rv.Group] = m
				}
				if old, ok := m[n.Term()]; ok && old != id {
					k.fail("election safety: group %s term %d has leaders %d and %d", rv.Group, n.Term(), old, id)
				}
				m[n.Term()] = id
			}
			key := fmt.Sprintf("%d/%s", id, rv.Group)
			cur := k.rafted[key]
			if cur.node != interface{}(n) {
				cur = raftCursor{node: n, next: rv.Storage.FirstIndex()}
			}
			cm := k.raftTerms[rv.Group]
			if cm == nil {
				cm = map[uint64]uint64{}
				k.raftTerms[rv.Group] = cm
			}
			if cur.next < rv.Storage.FirstIndex() {
				cur.next = rv.Storage.FirstIndex()
			}
			steps := 0
			for cur.next <= n.Commit() && cur.next <= rv.Storage.LastIndex() && steps < 512 {
				t, err := rv.Storage.Term(cur.next)
				if err != nil {
					break
				}
				if old, ok := cm[cur.next]; ok && old != t {
					k.fail("committed log disagreement: group %s index %d has terms %d and %d", rv.Group, cur.next, old, t)
				}
				cm[cur.next] = t
				cur.next++
				steps++
			}
			k.rafted[key] = cur
		}
	}
}

func (k *Checker) sampleLogs() {
	c := k.w.C
	for _, id := range c.IDs {
		nd := c.Nodes[id]
		if !nd.Alive {
			continue
		}
		for _, tp := range nd.B.Partitions() {
			p := nd.B.Partition(tp)
			if p == nil || p.Log() == nil {
				continue
			}
			k.scanReplica(id, tp, p.Log(), 256<<10)
		}
	}
}

func (k *Checker) scanReplica(id int32, tp cluster.TP, lg *seglog.Log, budget int) {
	key := replicaKey{id, tp}
	from := k.checked[key]
	if from < lg.StartOffset() || from > lg.EndOffset() {
		from = lg.StartOffset()
	}
	cm := k.canon[tp]
	if cm == nil {
		cm = map[int64]canonBatch{}
		k.canon[tp] = cm
	}
	for budget > 0 && from < lg.EndOffset() {
		data, next, err := lg.Read(from, 64<<10)
		if err != nil {
			// A corrupt replica is expected to stop serving; that is checked elsewhere.
			k.Counts["scan_read_errors"]++
			break
		}
		if len(data) == 0 {
			break
		}
		budget -= len(data)
		expect := int64(-1)
		var prevRaft uint64
		for pos := 0; pos < len(data); {
			h, err := record.Verify(data[pos:])
			if err != nil {
				k.fail("replica %d %v: log returned an invalid batch: %v", id, tp, err)
				return
			}
			raw := data[pos : pos+h.Total()]
			pos += h.Total()
			if h.LastOffset() < from {
				continue
			}
			if expect >= 0 && h.BaseOffset != expect {
				k.fail("replica %d %v: offsets not contiguous: expected %d got %d", id, tp, expect, h.BaseOffset)
			}
			if prevRaft != 0 && h.RaftIndex <= prevRaft {
				k.fail("replica %d %v: raft index not increasing at offset %d", id, tp, h.BaseOffset)
			}
			expect, prevRaft = h.LastOffset()+1, h.RaftIndex
			sum := digest(string(raw))
			if old, ok := cm[h.BaseOffset]; ok {
				if old.sum != sum || old.last != h.LastOffset() {
					k.fail("replica divergence: %v offset %d differs between replicas (broker %d)", tp, h.BaseOffset, id)
				}
			} else {
				cm[h.BaseOffset] = canonBatch{last: h.LastOffset(), sum: sum, raft: h.RaftIndex, raw: append([]byte(nil), raw...)}
			}
		}
		from = next
	}
	k.checked[key] = from
}

// ---- final verification ----

// FinalOpts says which end-state checks apply.
type FinalOpts struct {
	Groups      []string // groups whose delivery claims are checked
	Drained     bool     // readers and consumers had time to reach the log end
	CheckMemory bool
}

type logRec struct {
	off   int64
	value string
}

// LogOf returns the canonical committed records of a partition.
func (k *Checker) LogOf(tp cluster.TP) []logRec {
	cm := k.canon[tp]
	bases := make([]int64, 0, len(cm))
	for b := range cm {
		bases = append(bases, b)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	var out []logRec
	for _, b := range bases {
		batch, _, err := record.Decode(cm[b].raw)
		if err != nil {
			k.fail("canonical batch at %v/%d undecodable: %v", tp, b, err)
			continue
		}
		for _, r := range batch.Records {
			out = append(out, logRec{r.Offset, string(r.Value)})
		}
	}
	return out
}

// CheckFinal runs the end-state invariants. The cluster must have been healed
// and run to quiescence first.
func (k *Checker) CheckFinal(o FinalOpts) {
	k.Sample()
	w := k.w
	c := w.C
	// Replica convergence.
	if ctl := c.Controller(); ctl != nil {
		for tn, t := range ctl.B.MetaState().Topics {
			for i, pm := range t.Parts {
				tp := cluster.TP{Topic: tn, Partition: int32(i)}
				var ends []string
				same := true
				var end int64 = -1
				for _, r := range pm.Replicas {
					nd := c.Nodes[r]
					p := nd.B.Partition(tp)
					if !nd.Alive || p == nil || p.Log() == nil || p.Degraded() {
						k.fail("replica %d of %v is not serving after quiescence (alive=%v)", r, tp, nd.Alive)
						continue
					}
					e := p.Log().EndOffset()
					ends = append(ends, fmt.Sprintf("%d:%d", r, e))
					if end >= 0 && e != end {
						same = false
					}
					end = e
				}
				if !same {
					k.fail("replicas of %v did not converge: %s", tp, strings.Join(ends, " "))
				}
			}
		}
	} else {
		k.fail("no controller after quiescence")
	}

	// Per-partition ledger of what the logs contain.
	type occ struct{ offs []int64 }
	contents := map[cluster.TP]map[string]*occ{}
	for tp := range k.canon {
		m := map[string]*occ{}
		contents[tp] = m
		prevIdx := map[string]int{}
		for _, lr := range k.LogOf(tp) {
			o := m[lr.value]
			if o == nil {
				o = &occ{}
				m[lr.value] = o
			}
			o.offs = append(o.offs, lr.off)
			owner, ok := w.Attempted[lr.value]
			if !ok {
				k.fail("phantom record %q at %v offset %d was never produced", lr.value, tp, lr.off)
				continue
			}
			// Order within a producer: a producer keeps one batch in flight, so the
			// sequence index of first occurrences never decreases along the log.
			var idx int
			fmt.Sscanf(lr.value[strings.LastIndexByte(lr.value, '/')+1:], "%d", &idx)
			if len(o.offs) == 1 {
				if last, seen := prevIdx[owner]; seen && idx < last {
					k.fail("producer %s: record %q appears after a later record in %v", owner, lr.value, tp)
				} else {
					prevIdx[owner] = idx
				}
			}
		}
	}
	idem := map[string]bool{}
	for _, p := range w.Producers {
		idem[p.ID] = p.Idem
	}
	for v, owner := range w.Attempted {
		if !idem[owner] {
			continue
		}
		for tp, m := range contents {
			if o := m[v]; o != nil && len(o.offs) > 1 {
				k.fail("idempotent producer %s: %q duplicated in %v at offsets %v", owner, v, tp, o.offs)
			}
		}
	}
	// Durability and exact offsets of acknowledged writes.
	logs := map[cluster.TP]map[int64]string{}
	for tp := range k.canon {
		m := map[int64]string{}
		for _, lr := range k.LogOf(tp) {
			m[lr.off] = lr.value
		}
		logs[tp] = m
	}
	lost := 0
	for _, a := range w.Acked {
		tp := cluster.TP{Topic: a.Topic, Partition: a.Part}
		for i, v := range a.Vals {
			if got, ok := logs[tp][a.Base+int64(i)]; !ok || got != v {
				lost++
				if lost <= 5 {
					k.fail("acknowledged record lost or moved: %q acked at %v offset %d, log has %q (present=%v)", v, tp, a.Base+int64(i), got, ok)
				}
			}
		}
	}
	if lost > 5 {
		k.fail("... and %d more acknowledged records lost", lost-5)
	}
	// Readers agree with the final log.
	for _, r := range w.Readers {
		tp := cluster.TP{Topic: r.Topic, Partition: r.Part}
		for off, v := range r.Seen {
			if got, ok := logs[tp][off]; !ok || got != v {
				k.fail("reader %s saw %q at %v offset %d which is not in the final log (%q)", r.ID, v, tp, off, got)
				break
			}
		}
		if o.Drained && r.Off != int64(len(logs[tp])) {
			k.fail("reader %s stopped at offset %d, log has %d records", r.ID, r.Off, len(logs[tp]))
		}
	}
	// Group delivery: every acknowledged record was processed at least once.
	for _, gn := range o.Groups {
		var topics map[string]bool
		for _, gc := range w.Consumers {
			if gc.Group == gn {
				topics = map[string]bool{}
				for _, t := range gc.Topics {
					topics[t] = true
				}
			}
		}
		missing := 0
		for tp, m := range logs {
			if !topics[tp.Topic] {
				continue
			}
			for off, v := range m {
				if got, ok := k.processed[gn][tp][off]; !ok {
					missing++
					if missing <= 5 && o.Drained {
						k.fail("group %s never processed %v offset %d (%q)", gn, tp, off, v)
					}
				} else if got != v {
					k.fail("group %s processed %q at %v offset %d, log has %q", gn, got, tp, off, v)
				}
			}
		}
		if ctl := c.Controller(); ctl != nil && o.Drained {
			for tp, m := range logs {
				if !topics[tp.Topic] {
					continue
				}
				r := ctl.B.FetchOffsets(gn, []cluster.TP{tp})
				if r.Offsets[tp] != int64(len(m)) {
					k.fail("group %s committed offset for %v is %d, log end is %d", gn, tp, r.Offsets[tp], len(m))
				}
			}
		}
	}
	if o.CheckMemory {
		for _, id := range c.IDs {
			if st := c.Nodes[id].B.Status(); st.PendingBytes != 0 {
				k.fail("broker %d leaked %d bytes of produce memory accounting", id, st.PendingBytes)
			}
		}
	}
}
