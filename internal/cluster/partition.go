package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"path"
	"sort"
	"sync/atomic"

	"streamforge/internal/codec"
	"streamforge/internal/raft"
	"streamforge/internal/record"
	"streamforge/internal/seglog"
	"streamforge/internal/vfs"
)

const (
	entryProduce   = 1
	snapChunkBytes = 256 << 10
)

type pendingProduce struct {
	term     uint64
	cb       func(ProduceResp)
	acks     Acks
	bytes    int64
	deadline int64
}

type fetchWaiter struct {
	req      FetchReq
	deadline int64
	cb       func(FetchResp)
}

type ckpt struct {
	AppliedIndex uint64 `json:"applied_index"`
	EndOffset    int64  `json:"end_offset"`
}

// Partition is one replica of a topic partition: a Raft group whose state
// machine is the partition's segmented log. Only committed entries are written
// to the log, so the log never needs to be truncated for divergence.
type Partition struct {
	b    *Broker
	tp   TP
	name string
	dir  string
	cfg  TopicConfig
	rnd  *rand.Rand

	st   *raft.Storage
	node *raft.Node
	log  *seglog.Log

	pend    map[uint64]*pendingProduce
	pendB   int64
	waiters []*fetchWaiter

	degraded  bool // data log is behind its replication snapshot; not served
	offline   bool
	failErr   error
	retryAt   int64
	curTerm   uint64
	termStart uint64
	lastRole  raft.Role
	dirty     bool

	reportedTerm uint64
	reportedAt   int64
	doneReportAt int64
	maintAt      int64
	xfer         int
	scrubAt      int64

	// damaged is set (possibly from a background goroutine) when the data log
	// was found corrupt outside a request path; the next pump fail-stops the
	// replica so that it reopens, truncates at the damage and, if committed
	// data was lost, marks itself degraded.
	damaged atomic.Pointer[string]

	Report seglog.RecoveryReport
}

func partitionName(tp TP) string { return fmt.Sprintf("p/%s/%d", tp.Topic, tp.Partition) }

func newPartition(b *Broker, tp TP, cfg TopicConfig) *Partition {
	h := fnv.New64a()
	h.Write([]byte(tp.String()))
	return &Partition{b: b, tp: tp, name: partitionName(tp), cfg: cfg,
		dir:  path.Join(b.cfg.Dir, "partitions", tp.Topic, fmt.Sprint(tp.Partition)),
		rnd:  rand.New(rand.NewSource(b.cfg.Seed ^ int64(h.Sum64()))),
		pend: map[uint64]*pendingProduce{}}
}

func (p *Partition) logConfig() seglog.Config {
	c := seglog.DefaultConfig()
	if p.cfg.SegmentBytes > 0 {
		c.SegmentBytes = p.cfg.SegmentBytes
	}
	c.RetentionBytes = p.cfg.RetentionBytes
	c.RetentionMs = p.cfg.RetentionMs
	if p.cfg.DeleteRetentionMs > 0 {
		c.DeleteRetentionMs = p.cfg.DeleteRetentionMs
	}
	return c
}

// open recovers the replica from disk. initial is used only when the Raft log
// does not exist yet.
func (p *Partition) open(initial raft.Membership) error {
	fsys := p.b.cfg.FS
	st, err := raft.OpenStorage(fsys, path.Join(p.dir, "raft"), initial)
	if err != nil {
		return err
	}
	lg, rep, err := seglog.Open(fsys, path.Join(p.dir, "log"), p.logConfig())
	if err != nil {
		st.Close()
		return err
	}
	p.Report = rep
	var ck ckpt
	if raw, err := fsys.ReadFile(path.Join(p.dir, "applied.ckpt")); err == nil {
		_ = json.Unmarshal(raw, &ck)
	}
	p.degraded = lg.EndOffset() < ck.EndOffset
	if p.degraded {
		p.b.logf("partition degraded: log is behind its replication snapshot", "tp", p.tp.String(), "log_end", lg.EndOffset(), "snapshot_end", ck.EndOffset)
	}
	cfg := raft.Config{ID: p.b.cfg.ID, ElectionTick: p.b.cfg.ElectionTicks, HeartbeatTick: p.b.cfg.HeartbeatTicks,
		PreVote: true, CheckQuorum: true, Rand: rand.New(rand.NewSource(p.rnd.Int63())), Hooks: p}
	node, err := raft.New(cfg, st)
	if err != nil {
		st.Close()
		lg.Close()
		return err
	}
	p.st, p.log, p.node = st, lg, node
	node.SetCanLead(!p.degraded)
	p.offline, p.failErr = false, nil
	p.curTerm, p.termStart, p.lastRole = 0, 0, raft.Follower
	return nil
}

// failStop takes the replica offline after an I/O or corruption error. It is
// reopened (and so recovered) after a back-off.
func (p *Partition) failStop(err error) {
	p.b.logf("partition failed, going offline", "tp", p.tp.String(), "err", err.Error())
	p.b.metrics.partitionFailures++
	p.failAll(ErrUnavailable)
	if p.node != nil {
		p.st.Close()
		p.log.Close()
	}
	p.node, p.st, p.log = nil, nil, nil
	p.offline, p.failErr = true, err
	p.retryAt = p.b.cfg.Now() + p.b.cfg.RecoveryBackoffMs
}

func (p *Partition) pendIdx() []uint64 {
	idx := make([]uint64, 0, len(p.pend))
	for i := range p.pend {
		idx = append(idx, i)
	}
	sort.Slice(idx, func(i, j int) bool { return idx[i] < idx[j] })
	return idx
}

func (p *Partition) failAll(code ErrCode) {
	for _, idx := range p.pendIdx() {
		pd := p.pend[idx]
		p.b.acct.Release(pd.bytes)
		if pd.cb != nil {
			pd.cb(ProduceResp{Err: code, BaseOffset: -1, Leader: p.leaderHint()})
		}
		delete(p.pend, idx)
	}
	p.pendB = 0
	ws := p.waiters
	p.waiters = nil
	for _, w := range ws {
		w.cb(FetchResp{Err: code, Leader: p.leaderHint()})
	}
}

func (p *Partition) leaderHint() int32 {
	if p.node != nil && p.node.Lead() != 0 {
		return p.node.Lead()
	}
	if t := p.b.metaTopic(p.tp.Topic); t != nil && int(p.tp.Partition) < len(t.Parts) {
		return t.Parts[p.tp.Partition].Leader
	}
	return -1
}

func (p *Partition) close() {
	if p.node == nil {
		return
	}
	p.failAll(ErrShuttingDown)
	p.log.Sync()
	p.st.Close()
	p.log.Close()
	p.node = nil
}

// destroy closes the replica and removes its files (the broker was removed from
// the replica set).
func (p *Partition) destroy() {
	p.close()
	p.removeDir(p.dir)
}

func (p *Partition) removeDir(dir string) {
	fsys := p.b.cfg.FS
	names, err := fsys.List(dir)
	if err != nil {
		return
	}
	for _, n := range names {
		full := path.Join(dir, n)
		if _, lerr := fsys.List(full); lerr == nil {
			p.removeDir(full)
		}
		fsys.Remove(full)
	}
	fsys.Remove(dir)
	fsys.SyncDir(path.Dir(dir))
}

func (p *Partition) markDirty() { p.dirty = true }

func (p *Partition) step(m raft.Message) {
	if p.node == nil {
		return
	}
	p.node.Step(m)
	p.markDirty()
}

func (p *Partition) tick() {
	now := p.b.cfg.Now()
	if p.offline {
		if now >= p.retryAt {
			if err := p.open(raft.Membership{}); err != nil {
				p.retryAt = now + p.b.cfg.RecoveryBackoffMs
				p.failErr = err
			}
		}
		return
	}
	p.node.Tick()
	p.markDirty()
	p.expire(now)
	if p.node.Role() == raft.Leader {
		p.leaderDuties(now)
	}
	if now >= p.maintAt {
		p.maintAt = now + p.b.cfg.MaintMs + p.rnd.Int63n(p.b.cfg.MaintMs/2+1)
		p.maintenance(now)
	}
}

func (p *Partition) expire(now int64) {
	for _, idx := range p.pendIdx() {
		pd := p.pend[idx]
		if pd.cb != nil && now > pd.deadline {
			cb := pd.cb
			pd.cb = nil
			p.b.metrics.produceTimeouts++
			cb(ProduceResp{Err: ErrTimeout, BaseOffset: -1})
			_ = idx
		}
	}
	kept := p.waiters[:0]
	for _, w := range p.waiters {
		if now >= w.deadline {
			w.cb(p.fetchNow(w.req))
		} else {
			kept = append(kept, w)
		}
	}
	p.waiters = kept
}

func (p *Partition) maintenance(now int64) {
	run := p.b.cfg.Async
	if run == nil {
		run = func(f func()) { f() }
	}
	lg := p.log
	compact := p.cfg.Compact
	scrub := p.b.cfg.ScrubMs > 0 && now >= p.scrubAt
	if scrub {
		p.scrubAt = now + p.b.cfg.ScrubMs
	}
	run(func() {
		lg.EnforceRetention(now)
		if compact {
			lg.Compact(now)
		}
		if scrub {
			if probs, err := lg.Scrub(); err == nil && len(probs) > 0 {
				msg := fmt.Sprintf("scrub found damage in segment %d at %d: %s", probs[0].Segment, probs[0].Position, probs[0].Reason)
				p.damaged.Store(&msg)
			}
		}
	})
}

// observeRole tracks leadership changes and starts a leader term.
func (p *Partition) observeRole() {
	role := p.node.Role()
	if role == raft.Leader && p.curTerm != p.node.Term() {
		p.curTerm = p.node.Term()
		p.termStart = p.node.LastIndex()
		p.reportedAt = 0
	}
	if p.lastRole == raft.Leader && role != raft.Leader {
		p.curTerm = 0
		p.failAll(ErrNotLeader)
	}
	p.lastRole = role
}

func (p *Partition) ready() bool {
	return p.node != nil && !p.degraded && p.node.Role() == raft.Leader && p.node.Applied() >= p.termStart && p.curTerm == p.node.Term()
}

func (p *Partition) pump() {
	p.dirty = false
	if p.node == nil {
		return
	}
	if msg := p.damaged.Swap(nil); msg != nil {
		p.b.metrics.corruptReads++
		p.failStop(errors.New(*msg))
		return
	}
	rd, err := p.node.Ready()
	if err != nil {
		p.failStop(err)
		return
	}
	for _, m := range rd.Msgs {
		p.b.sendRaft(p.name, m)
	}
	p.observeRole()
	if len(rd.Committed) > 0 {
		if err := p.apply(rd.Committed); err != nil {
			p.failStop(err)
			return
		}
	}
	p.resolveLeaderAcks()
	p.maybeCompactWAL()
	if p.node != nil && p.node.Role() == raft.Leader && p.degraded {
		p.transferAway()
	}
}

func (p *Partition) transferAway() {
	var others []int32
	for _, v := range p.node.Members().Voters {
		if v != p.b.cfg.ID {
			others = append(others, v)
		}
	}
	if len(others) > 0 {
		p.xfer++
		p.node.TransferLeadership(others[p.xfer%len(others)])
	}
}

func (p *Partition) resolveLeaderAcks() {
	for _, idx := range p.pendIdx() {
		pd := p.pend[idx]
		if pd.acks == AcksLeader && pd.cb != nil && idx <= p.node.LastIndex() {
			cb := pd.cb
			pd.cb = nil
			cb(ProduceResp{Err: ErrNone, BaseOffset: -1})
		}
	}
}

func (p *Partition) apply(es []raft.Entry) error {
	for _, e := range es {
		if e.Type != raft.EntryNormal || p.degraded {
			p.resolve(e, ProduceResp{Err: ErrNone, BaseOffset: -1}, false)
			continue
		}
		if e.Index <= p.log.LastRaftIndex() {
			p.resolve(e, ProduceResp{Err: ErrNone, BaseOffset: -1}, false)
			continue
		}
		r := codec.NewReader(e.Data)
		kind := r.U8()
		appendTime := r.I64()
		raw := r.BytesNoCopy()
		if r.Err() != nil || kind != entryProduce {
			return fmt.Errorf("undecodable entry %d", e.Index)
		}
		h, err := record.Verify(raw)
		if err != nil {
			return fmt.Errorf("committed entry %d is corrupt: %w", e.Index, err)
		}
		resp := ProduceResp{}
		if h.ProducerID != 0 {
			if st, ok := p.log.Producer(h.ProducerID); ok {
				switch {
				case h.BaseSeq == st.FirstSeq && h.BaseSeq+int32(h.Count)-1 == st.LastSeq:
					resp = ProduceResp{BaseOffset: st.BaseOff, Duplicate: true}
					p.b.metrics.duplicates++
					p.resolve(e, resp, true)
					continue
				case h.BaseSeq != st.LastSeq+1:
					p.resolve(e, ProduceResp{Err: ErrOutOfOrderSequence, BaseOffset: -1}, true)
					continue
				}
			}
		}
		base, _, err := p.log.Append(raw, appendTime, e.Index)
		if err != nil {
			return err
		}
		p.b.metrics.appendedRecords += uint64(h.Count)
		p.b.metrics.appendedBytes += uint64(len(raw))
		resp.BaseOffset = base
		p.resolve(e, resp, true)
	}
	p.serveWaiters()
	return nil
}

func (p *Partition) resolve(e raft.Entry, resp ProduceResp, applied bool) {
	pd := p.pend[e.Index]
	if pd == nil {
		return
	}
	delete(p.pend, e.Index)
	p.pendB -= pd.bytes
	p.b.acct.Release(pd.bytes)
	if pd.term != e.Term {
		resp = ProduceResp{Err: ErrProposalLost, BaseOffset: -1, Leader: p.leaderHint()}
	}
	if pd.cb != nil {
		// An AcksLeader callback normally ran already, in resolveLeaderAcks, once
		// the entry was in the leader's log. If the entry was applied first (a
		// single replica commits at once) it must still be answered, or the
		// producer would wait for a response that never comes.
		if pd.acks == AcksLeader && resp.Err == ErrNone {
			resp.BaseOffset = -1
		}
		pd.cb(resp)
	}
}

func (p *Partition) maybeCompactWAL() {
	if p.node == nil || p.degraded {
		return
	}
	snap := p.st.Snapshot().Index
	app := p.node.Applied()
	if app <= snap || (int(app-snap) < p.b.cfg.SnapshotEntries && p.st.Bytes() < p.b.cfg.SnapshotBytes) {
		return
	}
	if err := p.log.Sync(); err != nil {
		p.failStop(err)
		return
	}
	raw, _ := json.Marshal(ckpt{AppliedIndex: app, EndOffset: p.log.EndOffset()})
	if err := vfs.WriteFileAtomic(p.b.cfg.FS, path.Join(p.dir, "applied.ckpt"), raw); err != nil {
		p.failStop(err)
		return
	}
	if err := p.node.CompactTo(app); err != nil {
		p.failStop(err)
		return
	}
	p.b.metrics.walCompactions++
}

// ---- requests ----

func (p *Partition) notLeaderResp() (ErrCode, int32) {
	if p.offline || p.degraded {
		return ErrUnavailable, -1
	}
	if p.node.Role() != raft.Leader {
		return ErrNotLeader, p.leaderHint()
	}
	if !p.ready() {
		return ErrUnavailable, p.b.cfg.ID
	}
	return ErrNone, 0
}

// produce proposes the batch. The caller has already reserved len(raw) bytes of
// memory; produce returns false (and the caller releases them) when the batch
// was not accepted for replication.
func (p *Partition) produce(req ProduceReq, raw []byte, cb func(ProduceResp)) bool {
	if p.node != nil {
		p.observeRole()
	}
	if p.node == nil || !p.ready() {
		code, hint := ErrUnavailable, int32(-1)
		if p.node != nil {
			code, hint = p.notLeaderResp()
		}
		cb(ProduceResp{Err: code, BaseOffset: -1, Leader: hint})
		return false
	}
	if p.b.cfg.MaxPendingPerPartition > 0 && len(p.pend) >= p.b.cfg.MaxPendingPerPartition {
		p.b.metrics.shed++
		cb(ProduceResp{Err: ErrOverloaded, BaseOffset: -1, ThrottleMs: 50})
		return false
	}
	w := codec.Writer{Buf: make([]byte, 0, len(raw)+16)}
	w.U8(entryProduce)
	w.I64(p.b.cfg.Now())
	w.Bytes(raw)
	idx, term, err := p.node.Propose(raft.EntryNormal, w.Buf)
	if err != nil {
		code := ErrNotLeader
		if errors.Is(err, raft.ErrProposalDropped) {
			code = ErrUnavailable
		}
		if p.node.Fatal() != nil {
			p.failStop(err)
			code = ErrUnavailable
		}
		cb(ProduceResp{Err: code, BaseOffset: -1, Leader: p.leaderHint()})
		return false
	}
	p.markDirty()
	n := int64(len(raw))
	pd := &pendingProduce{term: term, cb: cb, acks: req.Acks, bytes: n, deadline: p.b.cfg.Now() + p.b.cfg.ProduceTimeoutMs}
	p.pend[idx] = pd
	p.pendB += n
	if req.Acks == AcksNone {
		pd.cb = nil
		cb(ProduceResp{Err: ErrNone, BaseOffset: -1})
	}
	return true
}

func (p *Partition) fetch(req FetchReq, cb func(FetchResp)) {
	if p.node != nil {
		p.observeRole()
	}
	if p.node == nil || !p.ready() {
		code, hint := ErrUnavailable, int32(-1)
		if p.node != nil {
			code, hint = p.notLeaderResp()
		}
		cb(FetchResp{Err: code, Leader: hint})
		return
	}
	resp := p.fetchNow(req)
	if resp.Err == ErrNone && len(resp.Batches) == 0 && req.MaxWaitMs > 0 && req.Offset >= p.log.EndOffset() {
		p.waiters = append(p.waiters, &fetchWaiter{req: req, deadline: p.b.cfg.Now() + int64(req.MaxWaitMs), cb: cb})
		return
	}
	cb(resp)
}

func (p *Partition) fetchNow(req FetchReq) FetchResp {
	if p.node == nil || !p.ready() {
		code, hint := ErrUnavailable, int32(-1)
		if p.node != nil {
			code, hint = p.notLeaderResp()
		}
		return FetchResp{Err: code, Leader: hint}
	}
	resp := FetchResp{Leader: p.b.cfg.ID, LogStart: p.log.StartOffset(), HighWater: p.log.EndOffset()}
	maxB := int(req.MaxBytes)
	if maxB <= 0 || maxB > p.b.cfg.MaxFetchBytes {
		maxB = p.b.cfg.MaxFetchBytes
	}
	data, next, err := p.log.Read(req.Offset, maxB)
	if err != nil {
		var oe *seglog.OffsetRangeError
		switch {
		case errors.As(err, &oe):
			resp.Err = ErrOffsetOutOfRange
			resp.StartOffset = oe.Start
		case errors.Is(err, seglog.ErrCorrupt):
			resp.Err = ErrCorrupt
			p.b.metrics.corruptReads++
			p.failStop(err)
		default:
			resp.Err = ErrStorage
		}
		return resp
	}
	resp.Batches, resp.NextOffset = data, next
	return resp
}

func (p *Partition) serveWaiters() {
	if len(p.waiters) == 0 {
		return
	}
	kept := p.waiters[:0]
	for _, w := range p.waiters {
		if p.log != nil && w.req.Offset < p.log.EndOffset() {
			w.cb(p.fetchNow(w.req))
		} else {
			kept = append(kept, w)
		}
	}
	p.waiters = kept
}

func (p *Partition) listOffsets(spec int64) ListOffsetsResp {
	if p.node != nil {
		p.observeRole()
	}
	if p.node == nil || !p.ready() {
		code, hint := ErrUnavailable, int32(-1)
		if p.node != nil {
			code, hint = p.notLeaderResp()
		}
		return ListOffsetsResp{Err: code, Leader: hint}
	}
	switch spec {
	case OffsetEarliest:
		return ListOffsetsResp{Offset: p.log.StartOffset(), Leader: p.b.cfg.ID}
	case OffsetLatest:
		return ListOffsetsResp{Offset: p.log.EndOffset(), Leader: p.b.cfg.ID}
	}
	off, err := p.log.OffsetForTime(spec)
	if err != nil {
		return ListOffsetsResp{Err: ErrStorage}
	}
	return ListOffsetsResp{Offset: off, Leader: p.b.cfg.ID}
}

// ---- leader duties: reporting and reassignment ----

func (p *Partition) leaderDuties(now int64) {
	if !p.ready() {
		return
	}
	t := p.b.metaTopic(p.tp.Topic)
	if t == nil || int(p.tp.Partition) >= len(t.Parts) {
		return
	}
	pm := t.Parts[p.tp.Partition]
	if (pm.Leader != p.b.cfg.ID || pm.Term != p.node.Term()) && now-p.reportedAt >= p.b.cfg.ReportMs {
		p.reportedAt = now
		p.b.forwardMeta(&Command{Kind: CmdSetLeader, Topic: p.tp.Topic, Partition: p.tp.Partition, Leader: p.b.cfg.ID, Term: p.node.Term()})
	}
	if pm.Target != nil {
		p.driveReassign(pm, now)
	}
}

func contains32(s []int32, v int32) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// driveReassign moves the raft membership one single-server change at a time
// towards the target set: add learners, promote caught-up learners, remove
// replicas that are not wanted (handing off leadership first).
func (p *Partition) driveReassign(pm *PartMeta, now int64) {
	if p.node.PendingConf() {
		return
	}
	m := p.node.Members()
	self := p.b.cfg.ID
	propose := func(t raft.ConfChangeType, id int32) {
		if _, _, err := p.node.Propose(raft.EntryConfChange, raft.ConfChange{Type: t, Node: id}.Marshal()); err == nil {
			p.markDirty()
		}
	}
	for _, b := range pm.Target {
		if !m.IsMember(b) {
			propose(raft.AddLearner, b)
			return
		}
	}
	for _, l := range m.Learners {
		if contains32(pm.Target, l) {
			match, _, ok := p.node.Progress(l)
			if ok && match+16 >= p.node.LastIndex() {
				propose(raft.AddVoter, l)
				return
			}
			return
		}
		propose(raft.RemoveNode, l)
		return
	}
	for _, v := range m.Voters {
		if contains32(pm.Target, v) {
			continue
		}
		if v == self {
			// Hand leadership to a caught-up member of the target set first. A
			// candidate that cannot lead (degraded data log) ignores the
			// transfer, so rotate through the candidates across attempts.
			var cands []int32
			for _, t := range m.Voters {
				if contains32(pm.Target, t) {
					if match, _, ok := p.node.Progress(t); ok && match+16 >= p.node.LastIndex() {
						cands = append(cands, t)
					}
				}
			}
			if len(cands) > 0 {
				p.xfer++
				p.node.TransferLeadership(cands[p.xfer%len(cands)])
				p.markDirty()
			}
			return
		}
		propose(raft.RemoveNode, v)
		return
	}
	if now-p.doneReportAt >= p.b.cfg.ReportMs {
		p.doneReportAt = now
		reps := append([]int32(nil), m.Voters...)
		sort.Slice(reps, func(i, j int) bool { return reps[i] < reps[j] })
		p.b.forwardMeta(&Command{Kind: CmdReassignDone, Topic: p.tp.Topic, Partition: p.tp.Partition, Replicas: reps})
	}
}

// ---- snapshot transfer (raft.SnapshotHooks) ----

// SnapshotChunk streams the committed log batches from the follower's cursor up
// to the snapshot index. The cursor is the follower's log end offset; the first
// byte of a chunk flags that the follower must discard its log first (its end
// offset fell below this leader's retention start).
func (p *Partition) SnapshotChunk(meta raft.SnapshotMeta, cursor []byte) ([]byte, bool, error) {
	if p.log == nil {
		return nil, false, errors.New("partition offline")
	}
	r := codec.NewReader(cursor)
	start := r.I64()
	if r.Err() != nil {
		start = 0
	}
	w := codec.Writer{}
	if ls := p.log.StartOffset(); start < ls {
		w.U8(1)
		w.I64(ls)
		start = ls
	} else {
		w.U8(0)
		w.I64(0)
	}
	data, next, err := p.log.Read(start, snapChunkBytes)
	if err != nil {
		if errors.Is(err, seglog.ErrCorrupt) {
			msg := "snapshot read: " + err.Error()
			p.damaged.Store(&msg)
		}
		return nil, false, err
	}
	cut := false
	for pos := 0; pos < len(data); {
		h, err := record.ReadHeader(data[pos:])
		if err != nil {
			return nil, false, err
		}
		if h.RaftIndex > meta.Index {
			cut = true
			break
		}
		w.Buf = append(w.Buf, data[pos:pos+h.Total()]...)
		pos += h.Total()
	}
	return w.Buf, cut || next >= p.log.EndOffset(), nil
}

// InstallChunk absorbs snapshot data from the leader.
func (p *Partition) InstallChunk(meta raft.SnapshotMeta, data []byte, first, done bool) ([]byte, error) {
	if p.log == nil {
		return nil, errors.New("partition offline")
	}
	if !first && len(data) >= 9 {
		r := codec.NewReader(data)
		flag := r.U8()
		resetTo := r.I64()
		if flag == 1 {
			if err := p.log.Reset(resetTo); err != nil {
				return nil, err
			}
		}
		body := data[9:]
		for len(body) > 0 {
			h, err := record.Verify(body)
			if err != nil {
				return nil, err
			}
			if h.LastOffset() >= p.log.EndOffset() {
				if err := p.log.AppendRaw(body[:h.Total()]); err != nil {
					return nil, err
				}
			}
			body = body[h.Total():]
		}
	}
	if done {
		if err := p.log.Sync(); err != nil {
			return nil, err
		}
		raw, _ := json.Marshal(ckpt{AppliedIndex: meta.Index, EndOffset: p.log.EndOffset()})
		if err := vfs.WriteFileAtomic(p.b.cfg.FS, path.Join(p.dir, "applied.ckpt"), raw); err != nil {
			return nil, err
		}
		p.degraded = false
		p.node.SetCanLead(true)
	}
	w := codec.Writer{}
	w.I64(p.log.EndOffset())
	return w.Buf, nil
}

// Status is a snapshot of replica state for metrics and tests.
type PartitionStatus struct {
	TP        TP
	Role      raft.Role
	Term      uint64
	Lead      int32
	Commit    uint64
	Applied   uint64
	LastIndex uint64
	LogStart  int64
	LogEnd    int64
	LogBytes  int64
	Segments  int
	Degraded  bool
	Offline   bool
	Members   raft.Membership
	Pending   int
}

func (p *Partition) Status() PartitionStatus {
	s := PartitionStatus{TP: p.tp, Degraded: p.degraded, Offline: p.offline, Pending: len(p.pend)}
	if p.node != nil {
		s.Role, s.Term, s.Lead = p.node.Role(), p.node.Term(), p.node.Lead()
		s.Commit, s.Applied, s.LastIndex = p.node.Commit(), p.node.Applied(), p.node.LastIndex()
		s.Members = p.node.Members()
		s.LogStart, s.LogEnd, s.LogBytes, s.Segments = p.log.StartOffset(), p.log.EndOffset(), p.log.Size(), p.log.SegmentCount()
	}
	return s
}
