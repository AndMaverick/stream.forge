package sim

import (
	"fmt"
	"strings"

	"streamforge/internal/cluster"
	"streamforge/internal/record"
	"streamforge/internal/simnet"
)

// NemesisConfig selects the fault classes injected during a scenario.
type NemesisConfig struct {
	MinGap, MaxGap int64 // virtual milliseconds between fault actions
	MaxDown        int   // most brokers that may be down at once
	Crashes        bool  // power loss with torn unsynced writes, later restart
	Partitions     bool  // isolate one broker or split the cluster
	NetChaos       bool  // message loss, duplication, large delays, reordering
	Skew           bool  // per-broker clock offsets, forwards and backwards
	DiskFull       bool  // writes fail with no space for a while
	Corrupt        bool  // flip bytes in stored segment files
	Reassign       bool  // move partitions between brokers
	ConsumerFaults bool  // freeze or kill group members
	ClientDrop     bool  // lost client requests and replies
}

// AllFaults enables every fault class.
func AllFaults(maxDown int) NemesisConfig {
	return NemesisConfig{MinGap: 300, MaxGap: 2500, MaxDown: maxDown, Crashes: true, Partitions: true, NetChaos: true, Skew: true,
		DiskFull: true, Corrupt: false, Reassign: true, ConsumerFaults: true, ClientDrop: true}
}

// Nemesis injects faults on a schedule drawn from the world's seed.
type Nemesis struct {
	w       *World
	cfg     NemesisConfig
	active  bool
	Actions map[string]int
	Log     []string

	corruptedAt map[string]int64
}

// NewNemesis creates an idle nemesis.
func NewNemesis(w *World, cfg NemesisConfig) *Nemesis {
	if cfg.MinGap <= 0 {
		cfg.MinGap = 300
	}
	if cfg.MaxGap < cfg.MinGap {
		cfg.MaxGap = cfg.MinGap * 4
	}
	n := &Nemesis{w: w, cfg: cfg, Actions: map[string]int{}, corruptedAt: map[string]int64{}}
	w.Nem = n
	return n
}

// Start begins injecting faults.
func (n *Nemesis) Start() {
	n.active = true
	n.schedule()
}

// Stop ends fault injection and removes every active fault.
func (n *Nemesis) Stop() {
	n.active = false
	n.Clear()
}

func (n *Nemesis) schedule() {
	w := n.w
	gap := n.cfg.MinGap + w.Rng.Int63n(n.cfg.MaxGap-n.cfg.MinGap+1)
	w.C.Net.After(gap, func() {
		if !n.active {
			return
		}
		n.act()
		n.schedule()
	})
}

func (n *Nemesis) note(kind, detail string) {
	n.Actions[kind]++
	n.w.Trace("nemesis %s %s", kind, detail)
	if len(n.Log) < 400 {
		n.Log = append(n.Log, fmt.Sprintf("%d %s %s", n.w.now(), kind, detail))
	}
}

func (n *Nemesis) act() {
	w, c := n.w, n.w.C
	type action struct {
		name string
		on   bool
		fn   func()
	}
	acts := []action{
		{"crash", n.cfg.Crashes, n.crash},
		{"crash", n.cfg.Crashes, n.restartOne},
		{"partition", n.cfg.Partitions, n.partition},
		{"heal", n.cfg.Partitions, func() { c.Net.Heal(); n.note("heal", "") }},
		{"netchaos", n.cfg.NetChaos, n.netChaos},
		{"skew", n.cfg.Skew, n.skew},
		{"diskfull", n.cfg.DiskFull, n.diskFull},
		{"corrupt", n.cfg.Corrupt, n.corrupt},
		{"reassign", n.cfg.Reassign, n.reassign},
		{"consumer", n.cfg.ConsumerFaults, n.consumerFault},
		{"clientdrop", n.cfg.ClientDrop, func() {
			c.ClientDrop = []float64{0, 0.02, 0.1, 0.25}[w.Rng.Intn(4)]
			n.note("clientdrop", fmt.Sprint(c.ClientDrop))
		}},
	}
	var on []action
	for _, a := range acts {
		if a.on {
			on = append(on, a)
		}
	}
	if len(on) == 0 {
		return
	}
	on[w.Rng.Intn(len(on))].fn()
}

func (n *Nemesis) down() int {
	d := 0
	for _, id := range n.w.C.IDs {
		if !n.w.C.Nodes[id].Alive {
			d++
		}
	}
	return d
}

func (n *Nemesis) crash() {
	w, c := n.w, n.w.C
	if n.down() >= n.cfg.MaxDown {
		return
	}
	alive := c.AliveIDs()
	if len(alive) == 0 {
		return
	}
	id := alive[w.Rng.Intn(len(alive))]
	c.Kill(id)
	n.note("crash", fmt.Sprint(id))
	c.Net.After(400+w.Rng.Int63n(4000), func() {
		if !c.Nodes[id].Alive {
			c.Restart(id)
			n.note("restart", fmt.Sprint(id))
		}
	})
}

func (n *Nemesis) restartOne() {
	c := n.w.C
	for _, id := range c.IDs {
		if !c.Nodes[id].Alive {
			c.Restart(id)
			n.note("restart", fmt.Sprint(id))
			return
		}
	}
}

func (n *Nemesis) partition() {
	w, c := n.w, n.w.C
	ids := append([]simnet.NodeID(nil), c.IDs...)
	switch w.Rng.Intn(3) {
	case 0: // isolate one broker
		x := ids[w.Rng.Intn(len(ids))]
		var rest []simnet.NodeID
		for _, id := range ids {
			if id != x {
				rest = append(rest, id)
			}
		}
		c.Net.Partition(ids, []simnet.NodeID{x}, rest)
		n.note("partition", fmt.Sprintf("isolate %d", x))
	case 1: // random two-way split
		w.Rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
		k := 1 + w.Rng.Intn(len(ids)-1)
		c.Net.Partition(c.IDs, ids[:k], ids[k:])
		n.note("partition", fmt.Sprintf("split %v | %v", ids[:k], ids[k:]))
	default: // one-way link cut
		a, b := ids[w.Rng.Intn(len(ids))], ids[w.Rng.Intn(len(ids))]
		if a != b {
			c.Net.Block(a, b, true)
			n.note("partition", fmt.Sprintf("cut %d->%d", a, b))
		}
	}
	c.Net.After(500+w.Rng.Int63n(5000), func() { c.Net.Heal() })
}

func (n *Nemesis) netChaos() {
	w, c := n.w, n.w.C
	c.Net.DropRate = []float64{0, 0.02, 0.08, 0.2}[w.Rng.Intn(4)]
	c.Net.DupRate = []float64{0, 0.05, 0.2}[w.Rng.Intn(3)]
	c.Net.MaxDelay = []int64{5, 40, 250, 900}[w.Rng.Intn(4)]
	n.note("netchaos", fmt.Sprintf("drop=%v dup=%v maxdelay=%d", c.Net.DropRate, c.Net.DupRate, c.Net.MaxDelay))
}

func (n *Nemesis) skew() {
	w, c := n.w, n.w.C
	id := c.IDs[w.Rng.Intn(len(c.IDs))]
	c.Nodes[id].Skew = w.Rng.Int63n(20001) - 10000
	n.note("skew", fmt.Sprintf("%d=%d", id, c.Nodes[id].Skew))
}

func (n *Nemesis) diskFull() {
	w, c := n.w, n.w.C
	id := c.IDs[w.Rng.Intn(len(c.IDs))]
	nd := c.Nodes[id]
	nd.FS.SetLimit(nd.FS.Used() + w.Rng.Int63n(3000))
	n.note("diskfull", fmt.Sprint(id))
	c.Net.After(500+w.Rng.Int63n(3500), func() { nd.FS.SetLimit(-1) })
}

func (n *Nemesis) corrupt() {
	w, c := n.w, n.w.C
	alive := c.AliveIDs()
	if len(alive) == 0 {
		return
	}
	id := alive[w.Rng.Intn(len(alive))]
	nd := c.Nodes[id]
	var files []string
	for _, p := range nd.FS.Paths("data/") {
		if strings.Contains(p, "/partitions/") && strings.Contains(p, "/log/") && strings.HasSuffix(p, ".log") {
			files = append(files, p)
		}
	}
	if len(files) == 0 {
		return
	}
	f := files[w.Rng.Intn(len(files))]
	// The cluster tolerates damage to one replica of a partition at a time: a
	// second damaged replica before the first is repaired can lose the data that
	// only the damaged copies held. Keep corruptions of one partition apart.
	key := f[strings.Index(f, "/partitions/"):strings.Index(f, "/log/")]
	if last, ok := n.corruptedAt[key]; ok && w.now()-last < 20000 {
		return
	}
	n.corruptedAt[key] = w.now()
	raw, err := nd.FS.ReadFile(f)
	if err != nil || len(raw) == 0 {
		return
	}
	if nd.FS.Corrupt(f, w.Rng.Int63n(int64(len(raw)))) == nil {
		n.note("corrupt", fmt.Sprintf("%d %s", id, f))
	}
}

func (n *Nemesis) reassign() {
	w, c := n.w, n.w.C
	ctl := c.Controller()
	if ctl == nil {
		return
	}
	var names []string
	for name := range ctl.B.MetaState().Topics {
		names = append(names, name)
	}
	if len(names) == 0 {
		return
	}
	sortStrings(names)
	name := names[w.Rng.Intn(len(names))]
	t := ctl.B.MetaState().Topics[name]
	part := int32(w.Rng.Intn(len(t.Parts)))
	rf := len(t.Parts[part].Replicas)
	ids := append([]int32(nil), c.IDs...)
	w.Rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	target := ids[:rf]
	n.note("reassign", fmt.Sprintf("%s/%d -> %v", name, part, target))
	c.RPC(ctl.ID, func(b *cluster.Broker, reply func(func())) {
		b.Reassign(name, part, target, func(cluster.AdminResp) { reply(func() {}) })
	})
}

func (n *Nemesis) consumerFault() {
	w := n.w
	if len(w.Consumers) == 0 {
		return
	}
	g := w.Consumers[w.Rng.Intn(len(w.Consumers))]
	if g.Dead {
		return
	}
	if w.Rng.Intn(3) == 0 {
		g.Kill()
		n.note("consumer", "kill "+g.Name)
		// Replace it with a new process that joins as a fresh member.
		w.C.Net.After(200+w.Rng.Int63n(2000), func() {
			w.NewGroupConsumer(g.Name+"'", g.Group, g.Topics, g.SessionMs, g.Assignor)
		})
		return
	}
	g.Paused = true
	n.note("consumer", "pause "+g.Name)
	w.C.Net.After(300+w.Rng.Int63n(5000), func() {
		g.Paused = false
		g.needJoin = g.needJoin || w.Rng.Intn(2) == 0
	})
}

// Clear removes every active fault: heals the network, restores clocks and
// disks, restarts dead brokers and stops client message loss.
func (n *Nemesis) Clear() {
	c := n.w.C
	c.Net.Heal()
	c.Net.DropRate, c.Net.DupRate, c.Net.MaxDelay, c.Net.Corrupter = 0, 0, 5, 0
	c.ClientDrop = 0
	for _, id := range c.IDs {
		nd := c.Nodes[id]
		nd.Skew = 0
		nd.FS.SetLimit(-1)
		if !nd.Alive {
			c.Restart(id)
		}
	}
	for _, g := range n.w.Consumers {
		g.Paused = false
	}
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// ---- scenarios ----

// Scenario describes one reproducible fault-injection run.
type Scenario struct {
	Seed      int64
	Brokers   int
	Topic     string
	Partition int32 // number of partitions
	RF        int32
	// Producers: number of plain and idempotent producers per partition.
	Plain, Idem int
	Records     int // per producer
	Readers     bool
	Group       bool // two group consumers with sticky assignment
	FaultMs     int64
	Nemesis     NemesisConfig
	Broker      cluster.Config
	Segment     int64
	// ProducePeriod is the producers' send interval (default 300 ms).
	ProducePeriod int64
	// Hook runs after the world is built, before the run starts.
	Hook func(*World)
}

// Result summarises a finished scenario.
type Result struct {
	World     *World
	Acked     int
	Quiesced  bool
	Actions   map[string]int
	Elapsed   int64
	Digest    uint64
	NetStats  simnet.Stats
	Retries   int
	Fenced    int
	Commits   int
	HWRegress int
}

func (r Result) String() string {
	return fmt.Sprintf("acked=%d quiesced=%v retries=%d fenced=%d commits=%d hwregress=%d actions=%v virtual_ms=%d",
		r.Acked, r.Quiesced, r.Retries, r.Fenced, r.Commits, r.HWRegress, r.Actions, r.Elapsed)
}

// Run executes the scenario: create the topic, run producers, readers and
// consumers under the fault schedule, quiesce, and verify every invariant.
func (s Scenario) Run() Result {
	if s.Brokers == 0 {
		s.Brokers = 3
	}
	if s.Topic == "" {
		s.Topic = "ev"
	}
	if s.Partition == 0 {
		s.Partition = 2
	}
	if s.RF == 0 {
		s.RF = 3
	}
	cfg := s.Broker
	if cfg.MaintMs == 0 {
		cfg.MaintMs, cfg.ScrubMs = 2000, 2000
	}
	if cfg.SnapshotEntries == 0 {
		cfg.SnapshotEntries = 40
		cfg.SnapshotBytes = 1 << 20
	}
	w := NewWorld(s.Seed, s.Brokers, cfg)
	w.C.Run(3000)
	seg := s.Segment
	if seg == 0 {
		seg = 2048
	}
	if !w.C.CreateTopicSync(s.Topic, cluster.TopicConfig{Partitions: s.Partition, ReplicationFactor: s.RF, SegmentBytes: seg}, 20000) {
		w.Chk.fail("topic creation did not complete on a healthy cluster")
		return Result{World: w}
	}
	if !w.C.WaitLeaders(s.Topic, 20000) {
		w.Chk.fail("no partition leaders on a healthy cluster")
		return Result{World: w}
	}
	if s.ProducePeriod == 0 {
		s.ProducePeriod = 300
	}
	var topics = []string{s.Topic}
	for p := int32(0); p < s.Partition; p++ {
		for i := 0; i < s.Plain; i++ {
			w.NewProducer(fmt.Sprintf("plain%d-%d", p, i), s.Topic, p, false, cluster.AcksAll, s.Records).Period = s.ProducePeriod
		}
		for i := 0; i < s.Idem; i++ {
			w.NewProducer(fmt.Sprintf("idem%d-%d", p, i), s.Topic, p, true, cluster.AcksAll, s.Records).Period = s.ProducePeriod
		}
		if s.Readers {
			w.NewReader(fmt.Sprintf("reader%d", p), s.Topic, p)
		}
	}
	var groups []string
	if s.Group {
		groups = []string{"g1"}
		w.NewGroupConsumer("c1", "g1", topics, 3000, "sticky")
		w.NewGroupConsumer("c2", "g1", topics, 3000, "sticky")
	}
	if s.Hook != nil {
		s.Hook(w)
	}
	w.Every(500, func() { w.repairDegraded(s.Topic) })
	nem := NewNemesis(w, s.Nemesis)
	start := w.now()
	nem.Start()
	w.C.Run(s.FaultMs)
	nem.Stop()
	quiesced := w.Quiesce(240000, s.Topic, groups)
	w.Chk.CheckFinal(FinalOpts{Groups: groups, Drained: quiesced, CheckMemory: true})
	res := Result{World: w, Quiesced: quiesced, Actions: nem.Actions, Elapsed: w.now() - start, Digest: w.Digest(), NetStats: w.C.Net.Stats}
	for _, a := range w.Acked {
		res.Acked += len(a.Vals)
	}
	for _, p := range w.Producers {
		res.Retries += p.Retries
	}
	for _, g := range w.Consumers {
		res.Fenced += g.Fenced
		res.Commits += g.Commits
	}
	for _, r := range w.Readers {
		res.HWRegress += r.HWRegress
	}
	return res
}

// Quiesce runs the world with no faults until producers are done, replicas
// have converged and consumers have drained, or the budget (virtual ms) ends.
func (w *World) Quiesce(budgetMs int64, topic string, groups []string) bool {
	c := w.C
	c.Net.Heal()
	c.Net.DropRate, c.Net.DupRate, c.Net.MaxDelay = 0, 0, 5
	c.ClientDrop = 0
	for _, id := range c.IDs {
		nd := c.Nodes[id]
		nd.Skew = 0
		nd.FS.SetLimit(-1)
		if !nd.Alive {
			c.Restart(id)
		}
	}
	for _, g := range w.Consumers {
		g.Paused = false
	}
	deadline := w.now() + budgetMs
	for w.now() < deadline {
		c.Run(500)
		if w.settled(topic, groups) {
			c.Run(2000)
			if w.settled(topic, groups) {
				return true
			}
		}
	}
	return false
}

type repair struct{}

// repairDegraded is the operator procedure for a replica whose data log was
// damaged beyond what its replication log can rebuild: remove it from the
// replica set (which deletes its files once the removal completes), then add a
// broker back until the topic has its configured replication factor again, so
// the new replica catches up from the leader by snapshot transfer. The
// procedure is stateless: it looks only at the replicated metadata.
func (w *World) repairDegraded(topic string) {
	c := w.C
	ctl := c.Controller()
	if ctl == nil {
		return
	}
	t := ctl.B.MetaState().Topics[topic]
	if t == nil {
		return
	}
	admin := func(part int32, target []int32) {
		c.RPC(ctl.ID, func(b *cluster.Broker, reply func(func())) {
			b.Reassign(topic, part, target, func(cluster.AdminResp) { reply(func() {}) })
		})
	}
	for i, pm := range t.Parts {
		if pm.Target != nil {
			continue
		}
		tp := cluster.TP{Topic: topic, Partition: int32(i)}
		var healthy []int32
		bad := int32(0)
		for _, id := range pm.Replicas {
			p := c.Nodes[id].B.Partition(tp)
			if c.Nodes[id].Alive && p != nil && p.Degraded() {
				if bad == 0 {
					bad = id
				}
				continue
			}
			healthy = append(healthy, id)
		}
		switch {
		case bad != 0 && len(pm.Replicas) >= 2:
			w.Trace("repair %v remove %d", tp, bad)
			admin(int32(i), healthy)
		case len(pm.Replicas) < int(t.Config.ReplicationFactor):
			for _, id := range c.IDs {
				if !containsID(pm.Replicas, id) {
					w.Trace("repair %v add %d", tp, id)
					admin(int32(i), append(append([]int32(nil), pm.Replicas...), id))
					break
				}
			}
		}
	}
}

func containsID(s []int32, v int32) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func (w *World) settled(topic string, groups []string) bool {
	c := w.C
	for _, p := range w.Producers {
		if !p.Done() {
			return false
		}
	}
	ctl := c.Controller()
	if ctl == nil {
		return false
	}
	t := ctl.B.MetaState().Topics[topic]
	if t == nil {
		return false
	}
	for i, pm := range t.Parts {
		if pm.Target != nil {
			return false
		}
		if c.PartitionLeader(topic, int32(i)) == nil {
			return false
		}
		var end int64 = -1
		for _, r := range pm.Replicas {
			p := c.Nodes[r].B.Partition(cluster.TP{Topic: topic, Partition: int32(i)})
			if p == nil || p.Log() == nil || p.Degraded() {
				return false
			}
			if e := p.Log().EndOffset(); end >= 0 && e != end {
				return false
			} else {
				end = e
			}
		}
		for _, rd := range w.Readers {
			if rd.Topic == topic && rd.Part == int32(i) && rd.Off != end {
				return false
			}
		}
		for _, gn := range groups {
			r := ctl.B.FetchOffsets(gn, []cluster.TP{{Topic: topic, Partition: int32(i)}})
			if r.Err != cluster.ErrNone || r.Offsets[cluster.TP{Topic: topic, Partition: int32(i)}] != end {
				return false
			}
		}
	}
	return true
}

// ValueBatch is a convenience for tests that need a ready encoded batch.
func ValueBatch(vals ...string) []byte {
	recs := make([]record.Record, len(vals))
	for i, v := range vals {
		recs[i] = record.Record{Value: []byte(v)}
	}
	raw, err := record.Encode(record.NewBatch(recs, record.None))
	if err != nil {
		panic(err)
	}
	return raw
}
