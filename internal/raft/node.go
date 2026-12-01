package raft

import (
	"fmt"
	"math/rand"
	"sort"
)

// Config tunes a Node. Times are measured in ticks.
type Config struct {
	ID              ID
	ElectionTick    int // minimum ticks without a leader before campaigning (default 10)
	HeartbeatTick   int // ticks between leader heartbeats (default 1)
	MaxMsgBytes     int // soft cap on entry bytes per append message (default 512 KiB)
	PreVote         bool
	CheckQuorum     bool
	Rand            *rand.Rand
	Hooks           SnapshotHooks
	SnapshotStallTk int // ticks without snapshot progress before restarting it (default 4*ElectionTick)
}

type progState uint8

const (
	probe progState = iota
	replicate
	snapshotting
)

type progress struct {
	match, next  uint64
	state        progState
	probeSent    bool
	recentActive bool
	acked        bool // a response arrived since the last heartbeat round
	snapIdle     int
}

// Ready is the work the caller must perform after driving the node.
type Ready struct {
	// Msgs must be sent. They are only released after the log is durable.
	Msgs []Message
	// Committed entries are to be applied, in order. Entries of type
	// EntryNormal carry state machine commands.
	Committed []Entry
}

// Node is a Raft participant. It is not safe for concurrent use.
type Node struct {
	cfg  Config
	id   ID
	st   *Storage
	rnd  *rand.Rand
	fail error

	term uint64
	vote ID
	lead ID
	role Role

	commit    uint64
	applied   uint64
	persisted uint64
	members   Membership
	noLead    bool
	pendConf  uint64

	electionElapsed  int
	heartbeatElapsed int
	randTimeout      int

	votes    map[ID]bool
	prog     map[ID]*progress
	out      []Message
	transfer ID
}

// New creates a node over st. Existing state is recovered from st.
func New(cfg Config, st *Storage) (*Node, error) {
	if cfg.ElectionTick <= 0 {
		cfg.ElectionTick = 10
	}
	if cfg.HeartbeatTick <= 0 {
		cfg.HeartbeatTick = 1
	}
	if cfg.MaxMsgBytes <= 0 {
		cfg.MaxMsgBytes = 512 << 10
	}
	if cfg.SnapshotStallTk <= 0 {
		cfg.SnapshotStallTk = 4 * cfg.ElectionTick
	}
	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewSource(int64(cfg.ID)))
	}
	n := &Node{cfg: cfg, id: cfg.ID, st: st, rnd: cfg.Rand}
	hs := st.HardState()
	n.term, n.vote = hs.Term, hs.Vote
	n.commit = st.Snapshot().Index
	n.applied = n.commit
	n.persisted = st.LastIndex()
	n.recomputeMembers()
	n.resetTimers()
	return n, nil
}

// Fatal returns the storage error that stopped the node, if any.
func (n *Node) Fatal() error { return n.fail }

func (n *Node) setFatal(err error) {
	if n.fail == nil {
		n.fail = fmt.Errorf("raft node %d: %w", n.id, err)
	}
}

// Storage exposes the log (read-only use by invariant checkers and compaction).
func (n *Node) Storage() *Storage { return n.st }

func (n *Node) ID() ID              { return n.id }
func (n *Node) Term() uint64        { return n.term }
func (n *Node) Role() Role          { return n.role }
func (n *Node) Lead() ID            { return n.lead }
func (n *Node) Commit() uint64      { return n.commit }
func (n *Node) Applied() uint64     { return n.applied }
func (n *Node) Members() Membership { return n.members }
func (n *Node) LastIndex() uint64   { return n.st.LastIndex() }
func (n *Node) PendingConf() bool   { return n.pendConf > n.commit }
func (n *Node) quorum() int         { return len(n.members.Voters)/2 + 1 }
func (n *Node) promotable() bool    { return n.members.isVoter(n.id) }
func (n *Node) canCampaign() bool   { return n.promotable() && !n.noLead }

// SetCanLead controls whether this node may start elections or accept a
// leadership transfer. A node that cannot lead still votes and replicates, so
// quorums are unaffected; the broker uses it to keep replicas whose state
// machine is damaged from becoming leader.
func (n *Node) SetCanLead(ok bool) { n.noLead = !ok }
func (n *Node) lastTerm() uint64   { t, _ := n.st.Term(n.st.LastIndex()); return t }
func (n *Node) isLeader() bool     { return n.role == Leader }

// Progress returns the leader's view of a follower.
func (n *Node) Progress(id ID) (match, next uint64, ok bool) {
	if n.role != Leader {
		return 0, 0, false
	}
	p, ok := n.prog[id]
	if !ok {
		return 0, 0, false
	}
	return p.match, p.next, true
}

func (n *Node) recomputeMembers() {
	m := n.st.Snapshot().Members
	n.pendConf = 0
	first := n.st.FirstIndex()
	for i := first; i <= n.st.LastIndex(); i++ {
		es, err := n.st.Slice(i, i+1, 1<<30)
		if err != nil || len(es) == 0 {
			break
		}
		if es[0].Type == EntryConfChange {
			if cc, err := UnmarshalConfChange(es[0].Data); err == nil {
				m = m.Next(cc)
				n.pendConf = es[0].Index
			}
		}
	}
	n.members = m
}

// membersAt computes the configuration in effect at index.
func (n *Node) membersAt(index uint64) Membership {
	m := n.st.Snapshot().Members
	for i := n.st.FirstIndex(); i <= index && i <= n.st.LastIndex(); i++ {
		es, err := n.st.Slice(i, i+1, 1<<30)
		if err != nil || len(es) == 0 {
			break
		}
		if es[0].Type == EntryConfChange {
			if cc, err := UnmarshalConfChange(es[0].Data); err == nil {
				m = m.Next(cc)
			}
		}
	}
	return m
}

func (n *Node) resetTimers() {
	n.electionElapsed = 0
	n.heartbeatElapsed = 0
	n.randTimeout = n.cfg.ElectionTick + n.rnd.Intn(n.cfg.ElectionTick)
}

func (n *Node) persistHS() {
	if err := n.st.SetHardState(HardState{Term: n.term, Vote: n.vote}); err != nil {
		n.setFatal(err)
	}
}

func (n *Node) becomeFollower(term uint64, lead ID) {
	if term != n.term {
		n.term = term
		n.vote = 0
		n.persistHS()
	}
	n.role = Follower
	n.lead = lead
	n.votes = nil
	n.prog = nil
	n.transfer = 0
	n.resetTimers()
}

func (n *Node) send(m Message) {
	m.From = n.id
	if m.Term == 0 {
		m.Term = n.term
	}
	n.out = append(n.out, m)
}

// Tick advances logical time by one tick.
func (n *Node) Tick() {
	if n.fail != nil {
		return
	}
	n.electionElapsed++
	if n.role == Leader {
		n.heartbeatElapsed++
		if n.electionElapsed >= n.cfg.ElectionTick {
			n.electionElapsed = 0
			if n.cfg.CheckQuorum && !n.quorumActive() {
				n.becomeFollower(n.term, 0)
				return
			}
			for _, p := range n.prog {
				p.recentActive = false
			}
			if n.transfer != 0 {
				n.transfer = 0
			}
		}
		if n.heartbeatElapsed >= n.cfg.HeartbeatTick {
			n.heartbeatElapsed = 0
			n.heartbeat()
		}
		return
	}
	if n.canCampaign() && n.electionElapsed >= n.randTimeout {
		n.campaign(false)
	}
}

func (n *Node) quorumActive() bool {
	active := 0
	for _, id := range n.members.Voters {
		if id == n.id || (n.prog[id] != nil && n.prog[id].recentActive) {
			active++
		}
	}
	return active >= n.quorum()
}

func (n *Node) campaign(force bool) {
	if n.cfg.PreVote && !force {
		n.role = PreCandidate
		n.votes = map[ID]bool{n.id: true}
		n.lead = 0
		n.resetTimers()
		if n.tally(MsgPreVoteResp) {
			return
		}
		for _, id := range n.members.Voters {
			if id != n.id {
				n.send(Message{Type: MsgPreVote, To: id, Term: n.term + 1, Index: n.st.LastIndex(), LogTerm: n.lastTerm()})
			}
		}
		return
	}
	n.term++
	n.vote = n.id
	n.persistHS()
	n.role = Candidate
	n.lead = 0
	n.votes = map[ID]bool{n.id: true}
	n.resetTimers()
	if n.tally(MsgVoteResp) {
		return
	}
	for _, id := range n.members.Voters {
		if id != n.id {
			n.send(Message{Type: MsgVote, To: id, Index: n.st.LastIndex(), LogTerm: n.lastTerm(), Force: force})
		}
	}
}

// tally checks the vote count and advances the election when decided.
func (n *Node) tally(kind MsgType) bool {
	grants, rejects := 0, 0
	for _, id := range n.members.Voters {
		v, ok := n.votes[id]
		if !ok {
			continue
		}
		if v {
			grants++
		} else {
			rejects++
		}
	}
	switch {
	case grants >= n.quorum():
		if kind == MsgPreVoteResp {
			n.campaign(true)
		} else {
			n.becomeLeader()
		}
		return true
	case rejects >= n.quorum():
		n.becomeFollower(n.term, 0)
		return true
	}
	return false
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.lead = n.id
	n.votes = nil
	n.transfer = 0
	n.resetTimers()
	n.pendConf = n.st.LastIndex()
	last := n.st.LastIndex()
	n.prog = map[ID]*progress{}
	for _, id := range append(append([]ID(nil), n.members.Voters...), n.members.Learners...) {
		n.prog[id] = &progress{next: last + 1, recentActive: true}
	}
	if p := n.prog[n.id]; p != nil {
		p.match = n.persisted
	}
	n.appendEntries([]Entry{{Type: EntryNoop}})
}

// Propose appends a command to the log. It returns the index and term the entry
// was assigned; the entry is committed when it appears in Ready.Committed.
func (n *Node) Propose(typ EntryType, data []byte) (index, term uint64, err error) {
	if n.fail != nil {
		return 0, 0, n.fail
	}
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	if n.transfer != 0 || !n.members.IsMember(n.id) {
		return 0, 0, ErrProposalDropped
	}
	if typ == EntryConfChange {
		if n.pendConf > n.commit {
			return 0, 0, ErrConfPending
		}
		cc, err := UnmarshalConfChange(data)
		if err != nil {
			return 0, 0, err
		}
		next := n.members.Apply(cc)
		if len(next.Voters) == 0 {
			return 0, 0, fmt.Errorf("raft: change would leave no voters")
		}
		cc.Full, cc.Members = true, next
		data = cc.Marshal()
	}
	idx := n.st.LastIndex() + 1
	n.appendEntries([]Entry{{Type: typ, Data: data}})
	if n.fail != nil {
		return 0, 0, n.fail
	}
	return idx, n.term, nil
}

func (n *Node) appendEntries(es []Entry) {
	last := n.st.LastIndex()
	for i := range es {
		es[i].Term = n.term
		es[i].Index = last + uint64(i) + 1
	}
	if err := n.st.Append(es); err != nil {
		n.setFatal(err)
		return
	}
	for _, e := range es {
		if e.Type == EntryConfChange {
			n.applyConfEntry(e)
		}
	}
	n.bcastAppend()
}

func (n *Node) applyConfEntry(e Entry) {
	cc, err := UnmarshalConfChange(e.Data)
	if err != nil {
		return
	}
	n.members = n.members.Next(cc)
	n.pendConf = e.Index
	if n.role == Leader {
		switch cc.Type {
		case RemoveNode:
			delete(n.prog, cc.Node)
		default:
			if n.prog[cc.Node] == nil {
				n.prog[cc.Node] = &progress{next: n.st.LastIndex() + 1, recentActive: true}
			}
		}
	}
}

func (n *Node) bcastAppend() {
	ids := make([]ID, 0, len(n.prog))
	for id := range n.prog {
		if id != n.id {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		n.sendAppend(id, false)
	}
}

func (n *Node) heartbeat() {
	ids := make([]ID, 0, len(n.prog))
	for id := range n.prog {
		if id != n.id {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		p := n.prog[id]
		switch p.state {
		case replicate:
			if !p.acked && p.match+1 < p.next {
				p.next = p.match + 1 // assume loss, retransmit
			}
		case probe:
			p.probeSent = false
		case snapshotting:
			p.snapIdle++
			if p.snapIdle >= n.cfg.SnapshotStallTk {
				p.state = probe
				p.probeSent = false
				p.snapIdle = 0
			} else {
				continue
			}
		}
		p.acked = false
		n.sendAppend(id, true)
	}
}

func (n *Node) sendAppend(to ID, hb bool) {
	p := n.prog[to]
	if p == nil || p.state == snapshotting {
		return
	}
	if p.state == probe && p.probeSent && !hb {
		return
	}
	prev := p.next - 1
	prevTerm, err := n.st.Term(prev)
	var ents []Entry
	if err == nil {
		ents, err = n.st.Slice(p.next, n.st.LastIndex()+1, n.cfg.MaxMsgBytes)
	}
	if err != nil {
		n.sendSnapshot(to, p)
		return
	}
	n.send(Message{Type: MsgApp, To: to, Index: prev, LogTerm: prevTerm, Entries: ents, Commit: n.commit})
	if p.state == replicate && len(ents) > 0 {
		p.next = ents[len(ents)-1].Index + 1
	}
	if p.state == probe {
		p.probeSent = true
	}
}

func (n *Node) sendSnapshot(to ID, p *progress) {
	if n.cfg.Hooks == nil {
		return
	}
	p.state = snapshotting
	p.snapIdle = 0
	n.send(Message{Type: MsgSnap, To: to, Snap: n.st.Snapshot(), First: true})
}

func (n *Node) maybeCommit() bool {
	voters := n.members.Voters
	if len(voters) == 0 {
		return false
	}
	ms := make([]uint64, 0, len(voters))
	for _, id := range voters {
		if id == n.id {
			ms = append(ms, n.persisted)
		} else if p := n.prog[id]; p != nil {
			ms = append(ms, p.match)
		} else {
			ms = append(ms, 0)
		}
	}
	sort.Slice(ms, func(i, j int) bool { return ms[i] > ms[j] })
	cand := ms[n.quorum()-1]
	if cand <= n.commit {
		return false
	}
	if t, err := n.st.Term(cand); err != nil || t != n.term {
		return false
	}
	n.commit = cand
	return true
}

// Step processes one inbound message.
func (n *Node) Step(m Message) {
	if n.fail != nil || m.To != n.id {
		return
	}
	switch {
	case m.Term > n.term:
		if m.Type == MsgVote || m.Type == MsgPreVote {
			inLease := n.cfg.CheckQuorum && n.lead != 0 && n.electionElapsed < n.cfg.ElectionTick
			if !m.Force && inLease {
				return
			}
		}
		switch {
		case m.Type == MsgPreVote:
		case m.Type == MsgPreVoteResp && !m.Reject:
		case m.Type == MsgApp || m.Type == MsgSnap:
			n.becomeFollower(m.Term, m.From)
		default:
			n.becomeFollower(m.Term, 0)
		}
	case m.Term < n.term:
		switch m.Type {
		case MsgApp, MsgSnap:
			if n.cfg.CheckQuorum || n.cfg.PreVote {
				n.send(Message{Type: MsgAppResp, To: m.From})
			}
		case MsgPreVote:
			n.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgPreVote, MsgVote:
		n.handleVoteRequest(m)
	case MsgPreVoteResp:
		if n.role == PreCandidate && m.Term >= n.term+1 || n.role == PreCandidate && m.Reject {
			n.votes[m.From] = !m.Reject
			n.tally(MsgPreVoteResp)
		}
	case MsgVoteResp:
		if n.role == Candidate {
			n.votes[m.From] = !m.Reject
			n.tally(MsgVoteResp)
		}
	case MsgApp:
		if n.role == Candidate || n.role == PreCandidate {
			n.becomeFollower(m.Term, m.From)
		}
		if n.role == Follower {
			n.electionElapsed = 0
			n.lead = m.From
			n.handleAppend(m)
		}
	case MsgSnap:
		if n.role == Candidate || n.role == PreCandidate {
			n.becomeFollower(m.Term, m.From)
		}
		if n.role == Follower {
			n.electionElapsed = 0
			n.lead = m.From
			n.handleSnap(m)
		}
	case MsgAppResp:
		if n.role == Leader {
			n.handleAppResp(m)
		}
	case MsgSnapResp:
		if n.role == Leader {
			n.handleSnapResp(m)
		}
	case MsgTimeoutNow:
		if n.role == Follower && n.canCampaign() && m.From == n.lead {
			n.campaign(true)
		}
	}
}

func (n *Node) upToDate(lastIdx, lastTerm uint64) bool {
	mt := n.lastTerm()
	return lastTerm > mt || lastTerm == mt && lastIdx >= n.st.LastIndex()
}

func (n *Node) handleVoteRequest(m Message) {
	resp := MsgVoteResp
	if m.Type == MsgPreVote {
		resp = MsgPreVoteResp
	}
	if !n.promotable() {
		return
	}
	canVote := n.vote == m.From || (n.vote == 0 && n.lead == 0) || (m.Type == MsgPreVote && m.Term > n.term)
	if canVote && n.upToDate(m.Index, m.LogTerm) {
		if m.Type == MsgVote {
			n.electionElapsed = 0
			n.vote = m.From
			n.persistHS()
			n.send(Message{Type: resp, To: m.From})
		} else {
			n.send(Message{Type: resp, To: m.From, Term: m.Term})
		}
		return
	}
	n.send(Message{Type: resp, To: m.From, Reject: true})
}

func (n *Node) handleAppend(m Message) {
	if m.Index < n.commit {
		n.send(Message{Type: MsgAppResp, To: m.From, Index: m.Index, Match: n.commit})
		return
	}
	t, err := n.st.Term(m.Index)
	if err != nil || t != m.LogTerm {
		n.send(Message{Type: MsgAppResp, To: m.From, Index: m.Index, Reject: true, Hint: n.rejectHint(m.Index)})
		return
	}
	last := m.Index + uint64(len(m.Entries))
	var toAppend []Entry
	truncatedConf := false
	for i, e := range m.Entries {
		if e.Index <= n.st.LastIndex() {
			et, _ := n.st.Term(e.Index)
			if et == e.Term {
				continue
			}
			if e.Index <= n.commit {
				n.setFatal(fmt.Errorf("conflict at committed index %d", e.Index))
				return
			}
			for j := e.Index; j <= n.st.LastIndex(); j++ {
				if es, err := n.st.Slice(j, j+1, 1<<30); err == nil && len(es) == 1 && es[0].Type == EntryConfChange {
					truncatedConf = true
				}
			}
		}
		toAppend = m.Entries[i:]
		break
	}
	if len(toAppend) > 0 {
		if err := n.st.Append(toAppend); err != nil {
			n.setFatal(err)
			return
		}
		if truncatedConf {
			n.recomputeMembers()
		} else {
			for _, e := range toAppend {
				if e.Type == EntryConfChange {
					n.applyConfEntry(e)
				}
			}
		}
	}
	if c := minU(m.Commit, last); c > n.commit {
		n.commit = c
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Index: m.Index, Match: last})
}

func (n *Node) rejectHint(prev uint64) uint64 {
	last := n.st.LastIndex()
	if prev > last {
		return maxU(last, n.commit)
	}
	t, _ := n.st.Term(prev)
	i := prev
	for i > n.commit && i > n.st.FirstIndex() {
		pt, err := n.st.Term(i - 1)
		if err != nil || pt != t {
			break
		}
		i--
	}
	return maxU(i-1, n.commit)
}

func (n *Node) handleAppResp(m Message) {
	p := n.prog[m.From]
	if p == nil {
		return
	}
	p.recentActive = true
	p.acked = true
	if m.Reject {
		if m.Index <= p.match || (p.state == probe && m.Index != p.next-1) {
			return
		}
		next := minU(m.Hint+1, p.next-1)
		if next < p.match+1 {
			next = p.match + 1
		}
		p.next = next
		p.state = probe
		p.probeSent = false
		n.sendAppend(m.From, false)
		return
	}
	if m.Match > p.match {
		p.match = m.Match
	}
	if p.next < p.match+1 {
		p.next = p.match + 1
	}
	if p.state == probe {
		p.state = replicate
	}
	if n.maybeCommit() {
		n.afterCommit()
	}
	if n.transfer == m.From && p.match == n.st.LastIndex() {
		n.send(Message{Type: MsgTimeoutNow, To: m.From})
	}
	if n.role == Leader && p.next <= n.st.LastIndex() {
		n.sendAppend(m.From, false)
	}
}

// afterCommit lets followers learn the new commit index and handles a leader
// that has just committed its own removal.
func (n *Node) afterCommit() {
	if !n.members.IsMember(n.id) && n.commit >= n.pendConf {
		n.becomeFollower(n.term, 0)
		return
	}
	n.bcastAppend()
}

func (n *Node) handleSnap(m Message) {
	if m.Snap.Index <= n.commit {
		n.send(Message{Type: MsgSnapResp, To: m.From, Done: true, Match: n.commit, Snap: m.Snap})
		return
	}
	if n.cfg.Hooks == nil {
		n.send(Message{Type: MsgSnapResp, To: m.From, Reject: true, Snap: m.Snap})
		return
	}
	cursor, err := n.cfg.Hooks.InstallChunk(m.Snap, m.Data, m.First, m.Done)
	if err != nil {
		n.send(Message{Type: MsgSnapResp, To: m.From, Reject: true, Snap: m.Snap})
		return
	}
	if !m.Done {
		n.send(Message{Type: MsgSnapResp, To: m.From, Cursor: cursor, Snap: m.Snap})
		return
	}
	if err := n.st.InstallSnapshot(m.Snap); err != nil {
		n.setFatal(err)
		return
	}
	n.commit, n.applied, n.persisted = m.Snap.Index, m.Snap.Index, n.st.LastIndex()
	n.recomputeMembers()
	n.send(Message{Type: MsgSnapResp, To: m.From, Done: true, Match: m.Snap.Index, Snap: m.Snap})
}

func (n *Node) handleSnapResp(m Message) {
	p := n.prog[m.From]
	if p == nil || p.state != snapshotting {
		return
	}
	p.recentActive = true
	p.snapIdle = 0
	if m.Reject {
		p.state = probe
		p.probeSent = false
		return
	}
	if m.Done {
		if m.Match > p.match {
			p.match = m.Match
		}
		p.next = p.match + 1
		p.state = probe
		p.probeSent = false
		n.sendAppend(m.From, false)
		return
	}
	meta := n.st.Snapshot()
	data, done, err := n.cfg.Hooks.SnapshotChunk(meta, m.Cursor)
	if err != nil {
		p.state = probe
		p.probeSent = false
		return
	}
	n.send(Message{Type: MsgSnap, To: m.From, Snap: meta, Data: data, Done: done})
}

// TransferLeadership hands leadership to a caught-up voter.
func (n *Node) TransferLeadership(to ID) error {
	if n.role != Leader {
		return ErrNotLeader
	}
	if to == n.id || !n.members.isVoter(to) {
		return fmt.Errorf("raft: %d is not another voter", to)
	}
	n.transfer = to
	n.electionElapsed = 0
	if p := n.prog[to]; p != nil && p.match == n.st.LastIndex() {
		n.send(Message{Type: MsgTimeoutNow, To: to})
	} else {
		n.sendAppend(to, true)
	}
	return nil
}

// CompactTo discards log entries up to index, which must be applied.
func (n *Node) CompactTo(index uint64) error {
	if n.fail != nil {
		return n.fail
	}
	if index > n.applied {
		return fmt.Errorf("raft: compact index %d beyond applied %d", index, n.applied)
	}
	if index <= n.st.Snapshot().Index {
		return nil
	}
	if err := n.st.Sync(); err != nil {
		return err
	}
	return n.st.Compact(index, n.membersAt(index))
}

// Ready syncs the log to stable storage, then returns the outbound messages
// and the newly committed entries. An error means the node has stopped.
func (n *Node) Ready() (Ready, error) {
	var rd Ready
	if n.fail != nil {
		return rd, n.fail
	}
	if n.st.Dirty() {
		if err := n.st.Sync(); err != nil {
			n.setFatal(err)
			return rd, n.fail
		}
	}
	n.persisted = n.st.LastIndex()
	if n.role == Leader {
		if p := n.prog[n.id]; p != nil {
			p.match = n.persisted
		}
		if n.maybeCommit() {
			n.afterCommit()
		}
	}
	rd.Msgs, n.out = n.out, nil
	if n.commit > n.applied {
		es, err := n.st.Slice(n.applied+1, n.commit+1, 1<<30)
		if err != nil {
			n.setFatal(err)
			return rd, n.fail
		}
		rd.Committed = es
		n.applied = n.commit
	}
	return rd, nil
}

func minU(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

func maxU(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
