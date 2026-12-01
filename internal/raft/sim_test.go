package raft_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"testing"

	"streamforge/internal/raft"
	"streamforge/internal/simnet"
	"streamforge/internal/vfs"
)

// testSM is a trivial replicated state machine: the ordered list of applied
// commands. It applies idempotently by index, exactly like the partition state
// machine does, and snapshots as a whole-state blob.
type testSM struct {
	applied uint64
	cmds    []string
}

func (s *testSM) apply(e raft.Entry) {
	if e.Index <= s.applied {
		return
	}
	s.applied = e.Index
	if e.Type == raft.EntryNormal {
		s.cmds = append(s.cmds, string(e.Data))
	}
}

func (s *testSM) encode() []byte {
	var b bytes.Buffer
	binary.Write(&b, binary.BigEndian, s.applied)
	binary.Write(&b, binary.BigEndian, uint32(len(s.cmds)))
	for _, c := range s.cmds {
		binary.Write(&b, binary.BigEndian, uint32(len(c)))
		b.WriteString(c)
	}
	return b.Bytes()
}

func decodeSM(p []byte) *testSM {
	s, _ := tryDecodeSM(p)
	return s
}

// tryDecodeSM parses a snapshot blob and reports whether it is complete.
func tryDecodeSM(p []byte) (*testSM, bool) {
	s := &testSM{}
	if len(p) < 12 {
		return s, false
	}
	s.applied = binary.BigEndian.Uint64(p)
	n := int(binary.BigEndian.Uint32(p[8:]))
	pos := 12
	for i := 0; i < n; i++ {
		if pos+4 > len(p) {
			return s, false
		}
		l := int(binary.BigEndian.Uint32(p[pos:]))
		if pos+4+l > len(p) {
			return s, false
		}
		s.cmds = append(s.cmds, string(p[pos+4:pos+4+l]))
		pos += 4 + l
	}
	return s, pos == len(p)
}

type simNode struct {
	id       raft.ID
	fs       *vfs.Mem
	st       *raft.Storage
	n        *raft.Node
	sm       *testSM
	alive    bool
	gen      int
	lastDel  uint64
	recv     []byte // snapshot being received
	recvIdx  uint64
	snapIdx  uint64
	snapBlob []byte
	initial  raft.Membership
}

type committedEntry struct {
	term uint64
	typ  raft.EntryType
	data string
}

type cluster struct {
	t         *testing.T
	net       *simnet.Net
	nodes     map[raft.ID]*simNode
	ids       []raft.ID
	leaders   map[uint64]raft.ID
	committed map[uint64]committedEntry
	cfg       raft.Config
	compactAt uint64 // compact when applied-snap >= compactAt (0 = never)
	proposed  int
	installs  int
	rng       *rand.Rand
}

func newCluster(t *testing.T, seed int64, voters []raft.ID, extra []raft.ID, mod func(*raft.Config)) *cluster {
	c := &cluster{t: t, net: simnet.New(seed), nodes: map[raft.ID]*simNode{}, leaders: map[uint64]raft.ID{},
		committed: map[uint64]committedEntry{}, rng: rand.New(rand.NewSource(seed ^ 0x5eed))}
	c.cfg = raft.Config{ElectionTick: 10, HeartbeatTick: 1, PreVote: true, CheckQuorum: true}
	if mod != nil {
		mod(&c.cfg)
	}
	for _, id := range voters {
		c.addNode(id, raft.Membership{Voters: voters}, seed)
	}
	for _, id := range extra {
		c.addNode(id, raft.Membership{}, seed)
	}
	return c
}

func (c *cluster) addNode(id raft.ID, init raft.Membership, seed int64) {
	sn := &simNode{id: id, fs: vfs.NewMem(seed + int64(id)), initial: init, sm: &testSM{}}
	sn.fs.TornGarble = 0.3
	c.nodes[id] = sn
	c.ids = append(c.ids, id)
	sort.Slice(c.ids, func(i, j int) bool { return c.ids[i] < c.ids[j] })
	c.net.Register(id, func(from simnet.NodeID, p []byte) { c.deliver(sn, p) })
	c.start(sn)
}

type hooks struct {
	c *cluster
	n *simNode
}

// The snapshot cursor and every chunk carry the snapshot index so that a
// transfer interrupted by a newer snapshot restarts instead of mixing data.
func (h hooks) SnapshotChunk(meta raft.SnapshotMeta, cursor []byte) ([]byte, bool, error) {
	n := h.n
	if n.snapIdx != meta.Index || n.snapBlob == nil {
		return nil, false, fmt.Errorf("no snapshot blob for %d", meta.Index)
	}
	off := 0
	if len(cursor) == 12 && binary.BigEndian.Uint64(cursor) == meta.Index {
		off = int(binary.BigEndian.Uint32(cursor[8:]))
	}
	if off > len(n.snapBlob) {
		off = 0
	}
	end := off + 48
	if end > len(n.snapBlob) {
		end = len(n.snapBlob)
	}
	out := make([]byte, 12, 12+end-off)
	binary.BigEndian.PutUint64(out, meta.Index)
	binary.BigEndian.PutUint32(out[8:], uint32(off))
	out = append(out, n.snapBlob[off:end]...)
	return out, end == len(n.snapBlob), nil
}

func (h hooks) InstallChunk(meta raft.SnapshotMeta, data []byte, first, done bool) ([]byte, error) {
	n := h.n
	if first {
		n.recv, n.recvIdx = nil, meta.Index
	} else if len(data) >= 12 {
		idx := binary.BigEndian.Uint64(data)
		off := int(binary.BigEndian.Uint32(data[8:]))
		if idx != n.recvIdx {
			n.recv, n.recvIdx = nil, idx
		}
		if off == len(n.recv) {
			n.recv = append(n.recv, data[12:]...)
		}
	}
	cur := make([]byte, 12)
	binary.BigEndian.PutUint64(cur, n.recvIdx)
	binary.BigEndian.PutUint32(cur[8:], uint32(len(n.recv)))
	if done {
		sm, ok := tryDecodeSM(n.recv)
		if !ok || sm.applied < meta.Index {
			return nil, fmt.Errorf("incomplete snapshot")
		}
		n.sm = sm
		if err := vfs.WriteFileAtomic(n.fs, "n/snap.blob", n.recv); err != nil {
			return nil, err
		}
		n.snapIdx, n.snapBlob = meta.Index, append([]byte(nil), n.recv...)
		h.c.installs++
	}
	return cur, nil
}

// start (re)creates the node from its durable state.
func (c *cluster) start(sn *simNode) {
	sn.fs.MkdirAll("n")
	st, err := raft.OpenStorage(sn.fs, "n/raft", sn.initial)
	if err != nil {
		c.t.Fatalf("open storage: %v", err)
	}
	sn.st = st
	sn.sm = &testSM{}
	sn.snapBlob, sn.snapIdx = nil, 0
	if b, err := sn.fs.ReadFile("n/snap.blob"); err == nil && len(b) >= 12 {
		sn.sm = decodeSM(b)
		sn.snapBlob = b
		sn.snapIdx = binary.BigEndian.Uint64(b)
	}
	cfg := c.cfg
	cfg.ID = sn.id
	cfg.Rand = rand.New(rand.NewSource(int64(sn.id)*7919 + int64(sn.gen)))
	cfg.Hooks = hooks{c, sn}
	n, err := raft.New(cfg, st)
	if err != nil {
		c.t.Fatal(err)
	}
	sn.n = n
	sn.alive = true
	sn.lastDel = 0
	sn.gen++
	gen := sn.gen
	var tick func()
	tick = func() {
		if !sn.alive || sn.gen != gen {
			return
		}
		sn.n.Tick()
		c.pump(sn)
		c.net.After(10, tick)
	}
	c.net.After(int64(c.rng.Intn(10)), tick)
}

func (c *cluster) kill(id raft.ID) {
	sn := c.nodes[id]
	sn.alive = false
	c.net.SetDown(id, true)
	sn.fs.Crash()
}

func (c *cluster) restart(id raft.ID) {
	sn := c.nodes[id]
	if sn.alive {
		return
	}
	c.net.SetDown(id, false)
	c.start(sn)
}

func (c *cluster) deliver(sn *simNode, p []byte) {
	if !sn.alive {
		return
	}
	m, err := raft.UnmarshalMessage(p)
	if err != nil {
		return
	}
	sn.n.Step(m)
	c.pump(sn)
}

func (c *cluster) pump(sn *simNode) {
	if !sn.alive {
		return
	}
	rd, err := sn.n.Ready()
	if err != nil {
		sn.alive = false // fail-stop on storage error
		return
	}
	for _, m := range rd.Msgs {
		c.net.Send(m.From, m.To, m.Marshal())
	}
	for _, e := range rd.Committed {
		c.onCommit(sn, e)
		sn.sm.apply(e)
	}
	if c.compactAt > 0 && sn.n.Applied()-sn.st.Snapshot().Index >= c.compactAt {
		blob := sn.sm.encode()
		idx := sn.sm.applied
		if idx <= sn.n.Applied() && idx > sn.st.Snapshot().Index {
			if err := vfs.WriteFileAtomic(sn.fs, "n/snap.blob", blob); err == nil {
				if sn.n.CompactTo(idx) == nil {
					sn.snapBlob, sn.snapIdx = blob, idx
				}
			}
		}
	}
	c.checkLeader(sn)
}

func (c *cluster) onCommit(sn *simNode, e raft.Entry) {
	if e.Index <= sn.lastDel {
		c.t.Fatalf("node %d: commit index went backwards: %d after %d", sn.id, e.Index, sn.lastDel)
	}
	sn.lastDel = e.Index
	ce := committedEntry{e.Term, e.Type, string(e.Data)}
	if prev, ok := c.committed[e.Index]; ok {
		if prev != ce {
			c.t.Fatalf("STATE MACHINE SAFETY: index %d committed as %+v and %+v", e.Index, prev, ce)
		}
		return
	}
	c.committed[e.Index] = ce
}

func (c *cluster) checkLeader(sn *simNode) {
	if sn.n.Role() != raft.Leader {
		return
	}
	term := sn.n.Term()
	if prev, ok := c.leaders[term]; ok {
		if prev != sn.id {
			c.t.Fatalf("ELECTION SAFETY: term %d has leaders %d and %d", term, prev, sn.id)
		}
		return
	}
	c.leaders[term] = sn.id
	// Leader completeness: every entry committed in an earlier term is in this log.
	for idx, ce := range c.committed {
		if ce.term >= term {
			continue
		}
		if idx <= sn.st.Snapshot().Index {
			continue
		}
		t, err := sn.st.Term(idx)
		if err != nil || t != ce.term {
			c.t.Fatalf("LEADER COMPLETENESS: leader %d term %d lacks committed entry %d (term %d): %v got term %d", sn.id, term, idx, ce.term, err, t)
		}
	}
}

func (c *cluster) checkLogMatching() {
	for _, a := range c.ids {
		for _, b := range c.ids {
			if a >= b || !c.nodes[a].alive || !c.nodes[b].alive {
				continue
			}
			sa, sb := c.nodes[a].st, c.nodes[b].st
			lo := maxU(sa.FirstIndex(), sb.FirstIndex())
			hi := minU(sa.LastIndex(), sb.LastIndex())
			for i := hi; i >= lo && i > 0; i-- {
				ta, _ := sa.Term(i)
				tb, _ := sb.Term(i)
				if ta != tb {
					continue
				}
				ea, _ := sa.Slice(i, i+1, 1<<20)
				eb, _ := sb.Slice(i, i+1, 1<<20)
				if len(ea) != 1 || len(eb) != 1 || !bytes.Equal(ea[0].Data, eb[0].Data) || ea[0].Type != eb[0].Type {
					c.t.Fatalf("LOG MATCHING: nodes %d,%d same term %d at index %d but entries differ", a, b, ta, i)
				}
				// Same (index, term) implies identical prefix: spot check predecessor.
				if i > lo {
					pa, _ := sa.Term(i - 1)
					pb, _ := sb.Term(i - 1)
					if pa != pb {
						c.t.Fatalf("LOG MATCHING: prefix differs below index %d (nodes %d,%d)", i, a, b)
					}
				}
				break // highest common (index,term) found; lower ones follow by induction
			}
		}
	}
}

func maxU(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
func minU(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

func (c *cluster) leader() *simNode {
	var best *simNode
	for _, id := range c.ids {
		sn := c.nodes[id]
		if sn.alive && sn.n.Role() == raft.Leader && (best == nil || sn.n.Term() > best.n.Term()) {
			best = sn
		}
	}
	return best
}

func (c *cluster) propose(data string) bool {
	l := c.leader()
	if l == nil {
		return false
	}
	if _, _, err := l.n.Propose(raft.EntryNormal, []byte(data)); err != nil {
		return false
	}
	c.proposed++
	c.pump(l)
	return true
}

func (c *cluster) run(ms int64) {
	end := c.net.Now() + ms
	n := 0
	for c.net.Now() < end {
		c.net.RunFor(10)
		if n++; n%5 == 0 {
			c.checkLogMatching()
		}
	}
}

// converge verifies that all live members hold identical state machines.
func (c *cluster) converge() {
	var ref *simNode
	lead := c.leader()
	for _, id := range c.ids {
		sn := c.nodes[id]
		// Removed members may legitimately never learn of their removal.
		if !sn.alive || (lead != nil && !lead.n.Members().IsMember(id)) {
			continue
		}
		if ref == nil {
			ref = sn
			continue
		}
		if sn.sm.applied != ref.sm.applied || fmt.Sprint(sn.sm.cmds) != fmt.Sprint(ref.sm.cmds) {
			c.t.Fatalf("diverged: node %d applied=%d cmds=%d vs node %d applied=%d cmds=%d", sn.id, sn.sm.applied, len(sn.sm.cmds), ref.id, ref.sm.applied, len(ref.sm.cmds))
		}
	}
	// Every entry observed as committed appears in the final state machine, in order.
	if ref != nil {
		var idxs []uint64
		for i := range c.committed {
			idxs = append(idxs, i)
		}
		sort.Slice(idxs, func(i, j int) bool { return idxs[i] < idxs[j] })
		var want []string
		for _, i := range idxs {
			if ce := c.committed[i]; ce.typ == raft.EntryNormal {
				want = append(want, ce.data)
			}
		}
		if fmt.Sprint(want) != fmt.Sprint(ref.sm.cmds) {
			c.t.Fatalf("committed history (%d cmds) differs from final state (%d cmds)", len(want), len(ref.sm.cmds))
		}
	}
}

func seeds(def int) int {
	if v := os.Getenv("SF_SIM_SEEDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func TestElectionAndReplicationNoFaults(t *testing.T) {
	c := newCluster(t, 1, []raft.ID{1, 2, 3}, nil, nil)
	c.run(3000)
	if c.leader() == nil {
		t.Fatal("no leader elected")
	}
	for i := 0; i < 100; i++ {
		if !c.propose(fmt.Sprintf("cmd-%d", i)) {
			t.Fatalf("propose %d failed", i)
		}
		c.run(10)
	}
	c.run(2000)
	c.converge()
	if got := len(c.nodes[1].sm.cmds); got != 100 {
		t.Fatalf("applied %d commands", got)
	}
}

func TestSingleNodeCommitsImmediately(t *testing.T) {
	c := newCluster(t, 2, []raft.ID{1}, nil, nil)
	c.run(2000)
	if c.leader() == nil {
		t.Fatal("single node must elect itself")
	}
	for i := 0; i < 10; i++ {
		c.propose(fmt.Sprint(i))
	}
	c.run(100)
	if len(c.nodes[1].sm.cmds) != 10 {
		t.Fatalf("applied %d", len(c.nodes[1].sm.cmds))
	}
}

func TestRandomFaultsKeepSafety(t *testing.T) {
	for seed := int64(0); seed < int64(seeds(25)); seed++ {
		runFaultScenario(t, seed, 3+int(seed%3)*1, 0)
	}
}

func TestRandomFaultsWithSnapshots(t *testing.T) {
	for seed := int64(100); seed < 100+int64(seeds(15)); seed++ {
		runFaultScenario(t, seed, 3+int(seed%2)*2, 12)
	}
}

func runFaultScenario(t *testing.T, seed int64, nNodes int, compactAt uint64) {
	var voters []raft.ID
	for i := 1; i <= nNodes; i++ {
		voters = append(voters, raft.ID(i))
	}
	c := newCluster(t, seed, voters, nil, nil)
	c.compactAt = compactAt
	rng := rand.New(rand.NewSource(seed))
	c.run(1500)
	for step := 0; step < 150; step++ {
		switch rng.Intn(12) {
		case 0:
			c.net.DropRate = rng.Float64() * 0.25
		case 1:
			c.net.DupRate = rng.Float64() * 0.2
		case 2:
			c.net.MaxDelay = int64(5 + rng.Intn(250)) // wide delay range reorders messages
		case 3:
			perm := rng.Perm(nNodes)
			k := 1 + rng.Intn(nNodes-1)
			var g1, g2 []simnet.NodeID
			for i, p := range perm {
				if i < k {
					g1 = append(g1, voters[p])
				} else {
					g2 = append(g2, voters[p])
				}
			}
			c.net.Partition(voters, g1, g2)
		case 4:
			c.net.Heal()
		case 5:
			c.kill(voters[rng.Intn(nNodes)])
		case 6, 7:
			c.restart(voters[rng.Intn(nNodes)])
		}
		for k := 0; k < 3; k++ {
			if sn := c.nodes[voters[rng.Intn(nNodes)]]; sn.alive && sn.n.Role() == raft.Leader {
				if _, _, err := sn.n.Propose(raft.EntryNormal, []byte(fmt.Sprintf("s%d-%d-%d", seed, step, k))); err == nil {
					c.proposed++
					c.pump(sn)
				}
			}
		}
		c.run(int64(50 + rng.Intn(400)))
	}
	// Heal everything and let the cluster settle.
	c.net.DropRate, c.net.DupRate, c.net.MaxDelay = 0, 0, 5
	c.net.Heal()
	for _, id := range voters {
		c.restart(id)
	}
	c.run(8000)
	if c.leader() == nil {
		t.Fatalf("seed %d: no leader after healing", seed)
	}
	for i := 0; i < 5; i++ {
		c.propose(fmt.Sprintf("final-%d", i))
		c.run(200)
	}
	c.run(5000)
	c.converge()
	if len(c.committed) < 5 {
		t.Fatalf("seed %d: only %d entries committed", seed, len(c.committed))
	}
	if compactAt > 0 && seed == 100 {
		t.Logf("seed %d: snapshot installs=%d committed=%d", seed, c.installs, len(c.committed))
	}
}

func TestLaggingFollowerCatchesUpBySnapshot(t *testing.T) {
	c := newCluster(t, 7, []raft.ID{1, 2, 3}, nil, nil)
	c.compactAt = 10
	c.run(2000)
	lead := c.leader()
	var lag raft.ID
	for _, id := range c.ids {
		if id != lead.id {
			lag = id
			break
		}
	}
	c.kill(lag)
	for i := 0; i < 200; i++ {
		c.propose(fmt.Sprintf("x%d", i))
		c.run(20)
	}
	if c.leader().st.Snapshot().Index == 0 {
		t.Fatal("leader never compacted")
	}
	c.restart(lag)
	c.run(10000)
	c.converge()
	if c.installs == 0 {
		t.Fatal("follower caught up without a snapshot transfer; test is not exercising snapshots")
	}
	if len(c.nodes[lag].sm.cmds) != 200 {
		t.Fatalf("lagging follower applied %d of 200", len(c.nodes[lag].sm.cmds))
	}
}

func TestPreVotePreventsTermInflation(t *testing.T) {
	c := newCluster(t, 11, []raft.ID{1, 2, 3}, nil, nil)
	c.run(2000)
	lead := c.leader()
	termBefore := lead.n.Term()
	var iso raft.ID
	for _, id := range c.ids {
		if id != lead.id {
			iso = id
		}
	}
	c.net.Partition(c.ids, []simnet.NodeID{iso}, others(c.ids, iso))
	c.run(20000)
	if got := c.nodes[iso].n.Term(); got != termBefore {
		t.Fatalf("isolated node inflated its term from %d to %d", termBefore, got)
	}
	c.net.Heal()
	c.run(3000)
	if l := c.leader(); l == nil || l.id != lead.id || l.n.Term() != termBefore {
		t.Fatalf("rejoining node disrupted the leader")
	}
	// Without pre-vote the same scenario does inflate the term.
	c2 := newCluster(t, 11, []raft.ID{1, 2, 3}, nil, func(cf *raft.Config) { cf.PreVote = false; cf.CheckQuorum = false })
	c2.run(2000)
	l2 := c2.leader()
	var iso2 raft.ID
	for _, id := range c2.ids {
		if id != l2.id {
			iso2 = id
		}
	}
	t0 := l2.n.Term()
	c2.net.Partition(c2.ids, []simnet.NodeID{iso2}, others(c2.ids, iso2))
	c2.run(20000)
	if c2.nodes[iso2].n.Term() <= t0 {
		t.Fatal("control experiment: expected term inflation without pre-vote")
	}
}

func others(ids []raft.ID, not raft.ID) []simnet.NodeID {
	var out []simnet.NodeID
	for _, id := range ids {
		if id != not {
			out = append(out, id)
		}
	}
	return out
}

func TestCheckQuorumStepsDownIsolatedLeader(t *testing.T) {
	c := newCluster(t, 13, []raft.ID{1, 2, 3}, nil, nil)
	c.run(2000)
	lead := c.leader()
	c.net.Partition(c.ids, []simnet.NodeID{lead.id}, others(c.ids, lead.id))
	c.run(1000)
	if lead.n.Role() == raft.Leader {
		t.Fatal("isolated leader must step down under check-quorum")
	}
	// The isolated leader cannot commit.
	before := lead.n.Commit()
	lead.n.Propose(raft.EntryNormal, []byte("lost"))
	c.run(1000)
	if lead.n.Commit() != before {
		t.Fatal("commit advanced without a quorum")
	}
}

func TestMembershipChangesUnderFaults(t *testing.T) {
	for seed := int64(0); seed < int64(seeds(10)); seed++ {
		c := newCluster(t, 500+seed, []raft.ID{1, 2, 3}, []raft.ID{4, 5}, nil)
		c.compactAt = 15
		rng := rand.New(rand.NewSource(seed))
		c.run(2000)
		change := func(cc raft.ConfChange) {
			for try := 0; try < 200; try++ {
				if l := c.leader(); l != nil {
					if _, _, err := l.n.Propose(raft.EntryConfChange, cc.Marshal()); err == nil {
						c.pump(l)
						c.run(300)
						return
					}
				}
				c.run(100)
			}
			t.Fatalf("seed %d: could not apply %+v", seed, cc)
		}
		work := func(n int) {
			for i := 0; i < n; i++ {
				c.propose(fmt.Sprintf("w%d-%d", seed, c.proposed))
				c.run(int64(10 + rng.Intn(40)))
			}
		}
		work(30)
		change(raft.ConfChange{Type: raft.AddLearner, Node: 4})
		work(30)
		c.net.DropRate = 0.1
		c.net.DupRate = 0.1
		change(raft.ConfChange{Type: raft.AddVoter, Node: 4})
		work(20)
		change(raft.ConfChange{Type: raft.AddLearner, Node: 5})
		change(raft.ConfChange{Type: raft.AddVoter, Node: 5})
		work(20)
		// Remove whichever node leads, then another.
		if l := c.leader(); l != nil {
			change(raft.ConfChange{Type: raft.RemoveNode, Node: l.id})
		}
		c.run(3000)
		work(20)
		victim := raft.ID(0)
		for _, id := range c.ids {
			if sn := c.nodes[id]; sn.alive && sn.n.Members().IsMember(id) && sn.n.Role() != raft.Leader {
				victim = id
				break
			}
		}
		change(raft.ConfChange{Type: raft.RemoveNode, Node: victim})
		c.net.DropRate, c.net.DupRate = 0, 0
		c.run(6000)
		work(10)
		c.run(4000)
		c.converge()
		l := c.leader()
		if l == nil {
			t.Fatalf("seed %d: no leader", seed)
		}
		m := l.n.Members()
		if len(m.Voters) != 3 {
			t.Fatalf("seed %d: final voters %v", seed, m.Voters)
		}
	}
}

func TestConfChangeRejectedWhilePending(t *testing.T) {
	c := newCluster(t, 21, []raft.ID{1, 2, 3}, []raft.ID{4, 5}, nil)
	c.run(2000)
	l := c.leader()
	if _, _, err := l.n.Propose(raft.EntryConfChange, raft.ConfChange{Type: raft.AddLearner, Node: 4}.Marshal()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.n.Propose(raft.EntryConfChange, raft.ConfChange{Type: raft.AddLearner, Node: 5}.Marshal()); err != raft.ErrConfPending {
		t.Fatalf("second concurrent change must be refused, got %v", err)
	}
	if _, _, err := l.n.Propose(raft.EntryConfChange, raft.ConfChange{Type: raft.RemoveNode, Node: 9}.Marshal()); err == nil {
		t.Fatal("expected failure")
	}
}

func TestLeaderTransfer(t *testing.T) {
	c := newCluster(t, 31, []raft.ID{1, 2, 3}, nil, nil)
	c.run(2000)
	for i := 0; i < 20; i++ {
		c.propose(fmt.Sprint(i))
	}
	c.run(500)
	old := c.leader()
	var target raft.ID
	for _, id := range c.ids {
		if id != old.id {
			target = id
			break
		}
	}
	if err := old.n.TransferLeadership(target); err != nil {
		t.Fatal(err)
	}
	c.pump(old)
	c.run(2000)
	nl := c.leader()
	if nl == nil || nl.id != target {
		t.Fatalf("leadership did not move to %d", target)
	}
	c.propose("after")
	c.run(1000)
	c.converge()
}

func TestMessageRoundTrip(t *testing.T) {
	m := raft.Message{Type: raft.MsgSnap, From: 1, To: 2, Term: 9, Index: 4, LogTerm: 3,
		Entries: []raft.Entry{{Index: 5, Term: 3, Type: raft.EntryNormal, Data: []byte("abc")}, {Index: 6, Term: 3, Type: raft.EntryNoop}},
		Commit:  4, Reject: true, Match: 8, Hint: 2, Snap: raft.SnapshotMeta{Index: 7, Term: 2, Members: raft.Membership{Voters: []raft.ID{1, 2}, Learners: []raft.ID{3}}},
		Data: []byte("chunk"), First: true, Done: true, Cursor: []byte{1, 2}}
	got, err := raft.UnmarshalMessage(m.Marshal())
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", m) {
		t.Fatalf("round trip differs:\n%+v\n%+v", got, m)
	}
}

func FuzzUnmarshalMessage(f *testing.F) {
	m := raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3, Entries: []raft.Entry{{Index: 1, Term: 1, Data: []byte("x")}}}
	f.Add(m.Marshal())
	s := raft.Message{Type: raft.MsgSnap, Snap: raft.SnapshotMeta{Members: raft.Membership{Voters: []raft.ID{1}}}, Data: []byte("d")}
	f.Add(s.Marshal())
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := raft.UnmarshalMessage(b)
		if err != nil {
			return
		}
		m2, err := raft.UnmarshalMessage(m.Marshal())
		if err != nil || fmt.Sprintf("%+v", m) != fmt.Sprintf("%+v", m2) {
			t.Fatalf("re-marshal not stable: %v", err)
		}
	})
}

// Regression: a node that joins with no knowledge of the bootstrap
// configuration and catches up by replaying the log (no snapshot) must derive
// the group's real configuration. Before conf-change entries carried the full
// resulting membership it ended up believing it was the only voter and could
// elect itself leader of a one-node group.
func TestJoinerReplayingLogDerivesTrueMembership(t *testing.T) {
	c := newCluster(t, 77, []raft.ID{1, 2, 3}, []raft.ID{4}, nil) // compactAt 0: no snapshots
	c.run(2000)
	for i := 0; i < 10; i++ {
		c.propose(fmt.Sprintf("a%d", i))
		c.run(30)
	}
	for _, cc := range []raft.ConfChange{{Type: raft.AddLearner, Node: 4}, {Type: raft.AddVoter, Node: 4}} {
		l := c.leader()
		if _, _, err := l.n.Propose(raft.EntryConfChange, cc.Marshal()); err != nil {
			t.Fatal(err)
		}
		c.pump(l)
		c.run(500)
	}
	c.run(3000)
	want := c.leader().n.Members()
	got := c.nodes[4].n.Members()
	if fmt.Sprint(got) != fmt.Sprint(want) || len(want.Voters) != 4 {
		t.Fatalf("joiner configuration %v, group configuration %v", got, want)
	}
	if installs := c.installs; installs != 0 {
		t.Fatalf("test must exercise log replay, but %d snapshot installs happened", installs)
	}
}

func TestConfChangeRoundTrip(t *testing.T) {
	in := raft.ConfChange{Type: raft.AddVoter, Node: 7, Full: true, Members: raft.Membership{Voters: []raft.ID{1, 7}, Learners: []raft.ID{9}}}
	out, err := raft.UnmarshalConfChange(in.Marshal())
	if err != nil || fmt.Sprint(out) != fmt.Sprint(in) {
		t.Fatalf("round trip: %v %+v", err, out)
	}
	delta, err := raft.UnmarshalConfChange(raft.ConfChange{Type: raft.RemoveNode, Node: 3}.Marshal())
	if err != nil || delta.Full || delta.Node != 3 {
		t.Fatalf("delta round trip: %v %+v", err, delta)
	}
	if _, err := raft.UnmarshalConfChange([]byte{9, 0, 0, 0, 1, 0}); err == nil {
		t.Fatal("bad type accepted")
	}
}
