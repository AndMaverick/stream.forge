package cluster

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"path"
	"sort"
	"strconv"
	"strings"

	"streamforge/internal/codec"
	"streamforge/internal/raft"
	"streamforge/internal/record"
	"streamforge/internal/resource"
	"streamforge/internal/vfs"
)

// Config configures a Broker. Zero values select defaults.
type Config struct {
	ID    int32
	Peers map[int32]string // every broker in the cluster, including this one
	Dir   string
	FS    vfs.FS

	Now   func() int64                   // wall or virtual clock in milliseconds
	Send  func(to int32, payload []byte) // peer transport; may drop messages
	Async func(func())                   // runs background maintenance; nil runs inline
	Log   *slog.Logger
	Seed  int64

	ElectionTicks    int
	HeartbeatTicks   int
	PingTicks        int
	SessionCheckTick int
	SnapshotEntries  int
	SnapshotBytes    int64

	MaxBatchBytes          int
	MaxFetchBytes          int
	MaxPendingBytes        int64 // memory accountant limit for unacknowledged produce data
	MaxPendingPerPartition int
	ShedSoftFraction       float64
	ProduceBytesPerSec     float64 // per client id; <=0 disables
	ProduceBurstBytes      float64

	// OnMetaApply, when set, is called after the metadata state machine applies a
	// command (not for replays of already applied indexes). Tests and invariant
	// checkers use it; production leaves it nil.
	OnMetaApply func(broker int32, index uint64, cmd *Command, res Result, state *Meta)

	ProduceTimeoutMs  int64
	RecoveryBackoffMs int64
	MaintMs           int64
	// ScrubMs is the interval between full integrity scans of each replica's data
	// log (0 disables). A scan that finds damage fail-stops the replica.
	ScrubMs          int64
	ReportMs         int64
	TickMsHint       int64 // duration of one Tick in milliseconds (liveness windows)
	DefaultSessionMs int64
}

func (c *Config) defaults() {
	setI := func(p *int, v int) {
		if *p <= 0 {
			*p = v
		}
	}
	set64 := func(p *int64, v int64) {
		if *p <= 0 {
			*p = v
		}
	}
	setI(&c.ElectionTicks, 10)
	setI(&c.HeartbeatTicks, 1)
	setI(&c.PingTicks, 4)
	setI(&c.SessionCheckTick, 10)
	setI(&c.SnapshotEntries, 1024)
	set64(&c.SnapshotBytes, 16<<20)
	setI(&c.MaxBatchBytes, 4<<20)
	setI(&c.MaxFetchBytes, 4<<20)
	set64(&c.MaxPendingBytes, 256<<20)
	setI(&c.MaxPendingPerPartition, 4096)
	set64(&c.ProduceTimeoutMs, 15000)
	set64(&c.RecoveryBackoffMs, 1000)
	set64(&c.MaintMs, 30000)
	if c.ScrubMs == 0 {
		c.ScrubMs = 600000
	}
	set64(&c.ReportMs, 1000)
	set64(&c.DefaultSessionMs, 10000)
	if c.ProduceBurstBytes <= 0 {
		c.ProduceBurstBytes = c.ProduceBytesPerSec * 2
	}
	if c.Log == nil {
		c.Log = slog.New(slog.NewTextHandler(discard{}, nil))
	}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

type counters struct {
	produceRequests   uint64
	fetchRequests     uint64
	appendedRecords   uint64
	appendedBytes     uint64
	duplicates        uint64
	shed              uint64
	throttled         uint64
	produceTimeouts   uint64
	partitionFailures uint64
	corruptReads      uint64
	walCompactions    uint64
	peerBadMessages   uint64
	metaCommands      uint64
}

// Broker is one cluster member.
type Broker struct {
	cfg    Config
	ids    []int32
	meta   *metaGroup
	parts  map[TP]*Partition
	order  []TP
	acct   *resource.Accountant
	shed   resource.Shedder
	rate   map[string]*resource.Bucket
	rnd    *rand.Rand
	closed bool

	ticks     int64
	lastHeard map[int32]int64
	seen      map[string]int64
	expiring  map[string]bool
	memberSeq int64

	metrics counters

	reconcileSoon bool
}

// NewBroker opens (recovering if necessary) a broker's on-disk state.
func NewBroker(cfg Config) (*Broker, error) {
	cfg.defaults()
	b := &Broker{cfg: cfg, parts: map[TP]*Partition{}, rate: map[string]*resource.Bucket{},
		lastHeard: map[int32]int64{}, seen: map[string]int64{}, expiring: map[string]bool{},
		rnd: rand.New(rand.NewSource(cfg.Seed ^ int64(cfg.ID)*0x9e3779b9))}
	for id := range cfg.Peers {
		b.ids = append(b.ids, id)
	}
	sort.Slice(b.ids, func(i, j int) bool { return b.ids[i] < b.ids[j] })
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("broker %d is not in the peer list", cfg.ID)
	}
	b.acct = resource.NewAccountant(cfg.MaxPendingBytes)
	b.shed = resource.Shedder{SoftFraction: cfg.ShedSoftFraction}
	if err := cfg.FS.MkdirAll(cfg.Dir); err != nil {
		return nil, err
	}
	b.meta = newMetaGroup(b)
	if err := b.meta.open(); err != nil {
		return nil, err
	}
	b.reconcile()
	return b, nil
}

func (b *Broker) logf(msg string, kv ...any) {
	b.cfg.Log.Info(msg, append([]any{"broker", b.cfg.ID}, kv...)...)
}

func (b *Broker) ID() int32 { return b.cfg.ID }

func (b *Broker) metaTopic(name string) *Topic {
	if b.meta == nil || b.meta.state == nil {
		return nil
	}
	return b.meta.state.Topics[name]
}

// MetaState returns the locally applied metadata (read-only, for tests and tools).
func (b *Broker) MetaState() *Meta { return b.meta.state }

// Partition returns the local replica of tp, if any.
func (b *Broker) Partition(tp TP) *Partition { return b.parts[tp] }

// Partitions lists the local replicas in a stable order.
func (b *Broker) Partitions() []TP { return append([]TP(nil), b.order...) }

// Controller returns the broker this node believes leads the metadata group.
func (b *Broker) Controller() int32 {
	if b.meta.node == nil {
		return -1
	}
	if l := b.meta.node.Lead(); l != 0 {
		return l
	}
	return -1
}

func (b *Broker) sendRaft(group string, m raft.Message) {
	w := codec.Writer{}
	w.U8(1)
	w.Str(group)
	w.Bytes(m.Marshal())
	b.cfg.Send(m.To, w.Buf)
}

func (b *Broker) sendTo(to int32, kind uint8, body []byte) {
	w := codec.Writer{}
	w.U8(kind)
	w.Buf = append(w.Buf, body...)
	b.cfg.Send(to, w.Buf)
}

const (
	peerRaft    = 1
	peerPing    = 2
	peerMetaFwd = 3
)

// HandlePeer processes a message from another broker.
func (b *Broker) HandlePeer(from int32, payload []byte) {
	if b.closed {
		return
	}
	r := codec.NewReader(payload)
	switch r.U8() {
	case peerPing:
		b.lastHeard[from] = b.cfg.Now()
	case peerRaft:
		group := r.Str()
		raw := r.BytesNoCopy()
		if r.Done() != nil {
			b.metrics.peerBadMessages++
			return
		}
		m, err := raft.UnmarshalMessage(raw)
		if err != nil || m.From != from {
			b.metrics.peerBadMessages++
			return
		}
		b.lastHeard[from] = b.cfg.Now()
		if group == "meta" {
			b.meta.step(m)
			return
		}
		tp, ok := parsePartitionGroup(group)
		if !ok {
			b.metrics.peerBadMessages++
			return
		}
		if p := b.parts[tp]; p != nil {
			p.step(m)
		}
	case peerMetaFwd:
		cmd, err := UnmarshalCommand(r.BytesNoCopy())
		if err != nil {
			b.metrics.peerBadMessages++
			return
		}
		if b.meta.ready() {
			b.meta.propose(cmd, nil)
		}
	}
}

func parsePartitionGroup(g string) (TP, bool) {
	if !strings.HasPrefix(g, "p/") {
		return TP{}, false
	}
	rest := g[2:]
	i := strings.LastIndexByte(rest, '/')
	if i < 0 {
		return TP{}, false
	}
	n, err := strconv.ParseInt(rest[i+1:], 10, 32)
	if err != nil {
		return TP{}, false
	}
	return TP{rest[:i], int32(n)}, true
}

// forwardMeta submits an internal command to the controller without waiting for
// the result. Callers retry until they observe the effect.
func (b *Broker) forwardMeta(cmd *Command) {
	if b.meta.ready() {
		b.meta.propose(cmd, nil)
		return
	}
	if l := b.Controller(); l > 0 && l != b.cfg.ID {
		b.sendTo(l, peerMetaFwd, wrapBytes(cmd.Marshal()))
	}
}

// Tick advances logical time by one tick.
func (b *Broker) Tick() {
	if b.closed {
		return
	}
	b.ticks++
	if b.ticks%int64(b.cfg.PingTicks) == 0 {
		for _, id := range b.ids {
			if id != b.cfg.ID {
				b.sendTo(id, peerPing, nil)
			}
		}
	}
	b.meta.tick()
	for _, tp := range b.order {
		b.parts[tp].tick()
	}
	if b.ticks%int64(b.cfg.SessionCheckTick) == 0 {
		b.checkSessions()
	}
}

// Flush persists and releases the output of every group that has pending work.
// Call it after a batch of Tick/HandlePeer/request calls.
func (b *Broker) Flush() {
	if b.reconcileSoon {
		b.reconcileSoon = false
		b.reconcile()
	}
	for round := 0; round < 4; round++ {
		did := false
		if b.meta.dirty {
			b.meta.pump()
			did = true
		}
		for _, tp := range b.order {
			if p := b.parts[tp]; p != nil && p.dirty {
				p.pump()
				did = true
			}
		}
		if !did {
			return
		}
	}
}

// Close syncs and closes every local group.
func (b *Broker) Close() {
	if b.closed {
		return
	}
	b.Flush()
	b.closed = true
	for _, tp := range b.order {
		b.parts[tp].close()
	}
	b.meta.close()
}

// PrepareShutdown hands partition leadership to another replica so that a
// planned restart does not wait for an election timeout.
func (b *Broker) PrepareShutdown() {
	for _, tp := range b.order {
		p := b.parts[tp]
		if p.node != nil && p.node.Role() == raft.Leader {
			for _, v := range p.node.Members().Voters {
				if v != b.cfg.ID && b.alive(v) {
					p.node.TransferLeadership(v)
					p.markDirty()
					break
				}
			}
		}
	}
	if b.meta.node != nil && b.meta.node.Role() == raft.Leader {
		for _, v := range b.ids {
			if v != b.cfg.ID && b.alive(v) {
				b.meta.node.TransferLeadership(v)
				b.meta.dirty = true
				break
			}
		}
	}
	b.Flush()
}

func (b *Broker) alive(id int32) bool {
	if id == b.cfg.ID {
		return true
	}
	last, ok := b.lastHeard[id]
	return ok && b.cfg.Now()-last < int64(b.cfg.PingTicks)*3*b.tickMs()
}

func (b *Broker) tickMs() int64 { return b.cfg.tickMs() }

func (c *Config) tickMs() int64 {
	if c.TickMsHint > 0 {
		return c.TickMsHint
	}
	return 50
}

// reconcile starts replicas that the metadata assigns to this broker and stops
// those it no longer hosts.
func (b *Broker) reconcile() {
	st := b.meta.state
	want := map[TP]bool{}
	var names []string
	for n := range st.Topics {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		t := st.Topics[n]
		for i, pm := range t.Parts {
			if !contains32(pm.Replicas, b.cfg.ID) && !contains32(pm.Target, b.cfg.ID) {
				continue
			}
			tp := TP{n, int32(i)}
			want[tp] = true
			if b.parts[tp] != nil {
				continue
			}
			p := newPartition(b, tp, t.Config)
			initial := raft.Membership{}
			if contains32(pm.Replicas, b.cfg.ID) && pm.Term == 0 {
				initial.Voters = append(initial.Voters, pm.Replicas...)
				sort.Slice(initial.Voters, func(i, j int) bool { return initial.Voters[i] < initial.Voters[j] })
			}
			if err := p.open(initial); err != nil {
				p.offline, p.failErr = true, err
				p.retryAt = b.cfg.Now() + b.cfg.RecoveryBackoffMs
				b.logf("partition open failed", "tp", tp.String(), "err", err.Error())
			}
			b.parts[tp] = p
			b.order = append(b.order, tp)
		}
	}
	keep := b.order[:0]
	for _, tp := range b.order {
		if want[tp] {
			keep = append(keep, tp)
			continue
		}
		b.parts[tp].destroy()
		delete(b.parts, tp)
	}
	b.order = keep
	sort.Slice(b.order, func(i, j int) bool {
		a, c := b.order[i], b.order[j]
		if a.Topic != c.Topic {
			return a.Topic < c.Topic
		}
		return a.Partition < c.Partition
	})
}

// ---- consumer group sessions ----

func (b *Broker) checkSessions() {
	if !b.meta.ready() {
		return
	}
	now := b.cfg.Now()
	if b.ticks%int64(b.cfg.SessionCheckTick*5) == 0 {
		b.expiring = map[string]bool{}
	}
	var gnames []string
	for g := range b.meta.state.Groups {
		gnames = append(gnames, g)
	}
	sort.Strings(gnames)
	for _, gn := range gnames {
		g := b.meta.state.Groups[gn]
		var ids []string
		for id := range g.Members {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			key := gn + "\x00" + id
			last, ok := b.seen[key]
			if !ok {
				b.seen[key] = now
				continue
			}
			if now-last > g.Members[id].SessionMs && !b.expiring[key] {
				b.expiring[key] = true
				b.logf("expiring group member", "group", gn, "member", id)
				b.meta.propose(&Command{Kind: CmdLeaveGroup, Group: gn, Member: id}, nil)
			}
		}
	}
}

// ---- requests ----

func (b *Broker) clientBucket(client string) *resource.Bucket {
	if b.cfg.ProduceBytesPerSec <= 0 {
		return nil
	}
	bk := b.rate[client]
	if bk == nil {
		bk = resource.NewBucket(b.cfg.ProduceBytesPerSec, b.cfg.ProduceBurstBytes)
		b.rate[client] = bk
	}
	return bk
}

// Produce appends a batch to a partition this broker leads.
func (b *Broker) Produce(req ProduceReq, cb func(ProduceResp)) {
	b.metrics.produceRequests++
	fail := func(c ErrCode) { cb(ProduceResp{Err: c, BaseOffset: -1, Leader: -1}) }
	if b.closed {
		fail(ErrShuttingDown)
		return
	}
	if len(req.Batch) > b.cfg.MaxBatchBytes {
		fail(ErrMessageTooLarge)
		return
	}
	h, err := record.Verify(req.Batch)
	if err != nil || h.Total() != len(req.Batch) || h.Count == 0 || h.Control {
		fail(ErrInvalidRequest)
		return
	}
	tp := TP{req.Topic, req.Partition}
	t := b.metaTopic(req.Topic)
	if t == nil {
		fail(b.unknownTopicCode())
		return
	}
	if req.Partition < 0 || int(req.Partition) >= len(t.Parts) {
		fail(ErrUnknownPartition)
		return
	}
	p := b.parts[tp]
	if p == nil {
		cb(ProduceResp{Err: ErrNotLeader, BaseOffset: -1, Leader: t.Parts[req.Partition].Leader})
		return
	}
	now := b.cfg.Now()
	n := float64(len(req.Batch))
	if bk := b.clientBucket(req.ClientID); !bk.Allow(now, n) {
		b.metrics.throttled++
		cb(ProduceResp{Err: ErrThrottled, BaseOffset: -1, ThrottleMs: int32(bk.WaitMs(now, n))})
		return
	}
	prio := resource.Guaranteed
	if req.Acks == AcksNone {
		prio = resource.BestEffort
	}
	if !b.shed.Admit(prio, b.acct.Fraction()) || !b.acct.Reserve(int64(len(req.Batch))) {
		b.metrics.shed++
		cb(ProduceResp{Err: ErrOverloaded, BaseOffset: -1, ThrottleMs: 100})
		return
	}
	if !p.produce(req, req.Batch, cb) {
		b.acct.Release(int64(len(req.Batch)))
	}
}

// Fetch reads committed records from a partition this broker leads.
func (b *Broker) Fetch(req FetchReq, cb func(FetchResp)) {
	b.metrics.fetchRequests++
	if b.closed {
		cb(FetchResp{Err: ErrShuttingDown})
		return
	}
	t := b.metaTopic(req.Topic)
	if t == nil {
		cb(FetchResp{Err: b.unknownTopicCode()})
		return
	}
	if req.Partition < 0 || int(req.Partition) >= len(t.Parts) {
		cb(FetchResp{Err: ErrUnknownPartition})
		return
	}
	p := b.parts[TP{req.Topic, req.Partition}]
	if p == nil {
		cb(FetchResp{Err: ErrNotLeader, Leader: t.Parts[req.Partition].Leader})
		return
	}
	p.fetch(req, cb)
}

// ListOffsets resolves earliest, latest or by-timestamp offsets.
func (b *Broker) ListOffsets(topic string, part int32, spec int64) ListOffsetsResp {
	t := b.metaTopic(topic)
	if t == nil {
		return ListOffsetsResp{Err: b.unknownTopicCode()}
	}
	if part < 0 || int(part) >= len(t.Parts) {
		return ListOffsetsResp{Err: ErrUnknownPartition}
	}
	p := b.parts[TP{topic, part}]
	if p == nil {
		return ListOffsetsResp{Err: ErrNotLeader, Leader: t.Parts[part].Leader}
	}
	return p.listOffsets(spec)
}

// Metadata describes brokers and topics (all topics when names is empty).
func (b *Broker) Metadata(names []string) MetadataResp {
	resp := MetadataResp{Controller: b.Controller()}
	for _, id := range b.ids {
		resp.Brokers = append(resp.Brokers, BrokerInfo{ID: id, Addr: b.cfg.Peers[id], Alive: b.alive(id)})
	}
	if len(names) == 0 {
		for n := range b.meta.state.Topics {
			names = append(names, n)
		}
		sort.Strings(names)
	}
	for _, n := range names {
		t := b.meta.state.Topics[n]
		if t == nil {
			// A broker that has just restarted or been partitioned away holds an
			// older copy of the metadata; do not tell a client that a topic does
			// not exist until this copy is known to be current.
			resp.Topics = append(resp.Topics, TopicInfo{Name: n, Err: b.unknownTopicCode()})
			continue
		}
		ti := TopicInfo{Name: n, Config: t.Config}
		for i, pm := range t.Parts {
			pi := PartitionInfo{ID: int32(i), Leader: pm.Leader, Term: pm.Term, Replicas: pm.Replicas, Target: pm.Target}
			if p := b.parts[TP{n, int32(i)}]; p != nil && p.node != nil && p.node.Lead() != 0 && p.node.Term() >= pm.Term {
				pi.Leader, pi.Term = p.node.Lead(), p.node.Term()
			}
			ti.Partitions = append(ti.Partitions, pi)
		}
		resp.Topics = append(resp.Topics, ti)
	}
	return resp
}

// unknownTopicCode is the answer for a topic this broker does not know. A broker
// that has just restarted or been partitioned away holds an older copy of the
// metadata, and a client with a cached leader address can reach it directly, so
// every request path reports the retriable unavailable until the copy is current
// and only then the final unknown_topic.
func (b *Broker) unknownTopicCode() ErrCode {
	if !b.metaCurrent() {
		return ErrUnavailable
	}
	return ErrUnknownTopic
}

// metaCurrent reports whether this broker's copy of the metadata has applied
// everything it knows to be committed and has a leader to learn more from.
func (b *Broker) metaCurrent() bool {
	if b.meta.ready() {
		return true
	}
	n := b.meta.node
	return n != nil && n.Lead() != 0 && n.Applied() >= n.Commit()
}

func (b *Broker) notController() (ErrCode, int32) { return ErrNotController, b.Controller() }

// CreateTopic registers a topic and places its replicas on live brokers.
func (b *Broker) CreateTopic(name string, cfg TopicConfig, cb func(CreateTopicResp)) {
	if !b.meta.ready() {
		_, c := b.notController()
		cb(CreateTopicResp{Err: ErrNotController, Controller: c})
		return
	}
	if cfg.ReplicationFactor <= 0 {
		cfg.ReplicationFactor = 1
	}
	if cfg.Partitions <= 0 {
		cfg.Partitions = 1
	}
	var cands []int32
	for _, id := range b.ids {
		if b.alive(id) {
			cands = append(cands, id)
		}
	}
	assign, ok := b.meta.state.PlaceReplicas(cands, int(cfg.Partitions), int(cfg.ReplicationFactor))
	if !ok {
		cb(CreateTopicResp{Err: ErrInvalidReplication, Controller: b.cfg.ID})
		return
	}
	b.meta.propose(&Command{Kind: CmdCreateTopic, Topic: name, Config: cfg, Assignments: assign}, func(r Result) {
		cb(CreateTopicResp{Err: r.Err, Controller: b.Controller()})
	})
}

// Reassign sets the target replica set of a partition.
func (b *Broker) Reassign(topic string, part int32, target []int32, cb func(AdminResp)) {
	if !b.meta.ready() {
		cb(AdminResp{Err: ErrNotController, Controller: b.Controller()})
		return
	}
	b.meta.propose(&Command{Kind: CmdReassign, Topic: topic, Partition: part, Replicas: target}, func(r Result) {
		cb(AdminResp{Err: r.Err, Controller: b.Controller()})
	})
}

func (b *Broker) newMemberID() string {
	b.memberSeq++
	return fmt.Sprintf("m%d-%d-%x", b.cfg.ID, b.memberSeq, b.rnd.Int63()&0xffffff)
}

// JoinGroup adds or refreshes a member and returns its assignment.
func (b *Broker) JoinGroup(req JoinGroupReq, cb func(JoinGroupResp)) {
	if !b.meta.ready() {
		cb(JoinGroupResp{Err: ErrNotController, Controller: b.Controller()})
		return
	}
	if req.Group == "" || len(req.Topics) == 0 {
		cb(JoinGroupResp{Err: ErrInvalidRequest})
		return
	}
	if req.Member == "" {
		req.Member = b.newMemberID()
	}
	if req.SessionMs <= 0 {
		req.SessionMs = b.cfg.DefaultSessionMs
	}
	b.meta.propose(&Command{Kind: CmdJoinGroup, Group: req.Group, Member: req.Member, Topics: req.Topics,
		SessionMs: req.SessionMs, Assignor: req.Assignor}, func(r Result) {
		if r.Err == ErrNone {
			b.seen[req.Group+"\x00"+req.Member] = b.cfg.Now()
		}
		cb(JoinGroupResp{Err: r.Err, Controller: b.Controller(), Member: r.Member, Generation: r.Generation, Assignment: r.Assignment})
	})
}

// Heartbeat keeps a member's session alive and reports generation changes.
func (b *Broker) Heartbeat(group, member string, generation int32) GroupResp {
	if !b.meta.ready() {
		return GroupResp{Err: ErrNotController, Controller: b.Controller()}
	}
	g := b.meta.state.Groups[group]
	if g == nil || g.Members[member] == nil {
		return GroupResp{Err: ErrUnknownMember, Controller: b.cfg.ID}
	}
	b.seen[group+"\x00"+member] = b.cfg.Now()
	if generation != g.Generation {
		return GroupResp{Err: ErrIllegalGeneration, Controller: b.cfg.ID, Generation: g.Generation}
	}
	return GroupResp{Controller: b.cfg.ID, Generation: g.Generation}
}

// LeaveGroup removes a member and triggers a rebalance.
func (b *Broker) LeaveGroup(group, member string, cb func(GroupResp)) {
	if !b.meta.ready() {
		cb(GroupResp{Err: ErrNotController, Controller: b.Controller()})
		return
	}
	b.meta.propose(&Command{Kind: CmdLeaveGroup, Group: group, Member: member}, func(r Result) {
		cb(GroupResp{Err: r.Err, Controller: b.Controller(), Generation: r.Generation})
	})
}

// CommitOffsets stores consumer offsets, fenced by group generation.
func (b *Broker) CommitOffsets(req CommitReq, cb func(GroupResp)) {
	if !b.meta.ready() {
		cb(GroupResp{Err: ErrNotController, Controller: b.Controller()})
		return
	}
	b.meta.propose(&Command{Kind: CmdCommitOffsets, Group: req.Group, Member: req.Member, Generation: req.Generation, Offsets: req.Offsets}, func(r Result) {
		cb(GroupResp{Err: r.Err, Controller: b.Controller(), Generation: r.Generation})
	})
}

// FetchOffsets returns committed offsets (-1 when none) for the partitions.
func (b *Broker) FetchOffsets(group string, tps []TP) FetchOffsetsResp {
	if !b.meta.ready() {
		return FetchOffsetsResp{Err: ErrNotController, Controller: b.Controller()}
	}
	out := map[TP]int64{}
	g := b.meta.state.Groups[group]
	for _, tp := range tps {
		out[tp] = -1
		if g != nil {
			if e, ok := g.Offsets[offKey(tp)]; ok {
				out[tp] = e.Offset
			}
		}
	}
	return FetchOffsetsResp{Controller: b.cfg.ID, Offsets: out}
}

// AllocProducerID returns a cluster-unique producer id for idempotent producers.
func (b *Broker) AllocProducerID(cb func(PIDResp)) {
	if !b.meta.ready() {
		cb(PIDResp{Err: ErrNotController, Controller: b.Controller()})
		return
	}
	b.meta.propose(&Command{Kind: CmdAllocPID}, func(r Result) {
		cb(PIDResp{Err: r.Err, Controller: b.Controller(), ProducerID: r.PID})
	})
}

// Status summarises broker health for probes and metrics.
type Status struct {
	ID           int32
	Controller   int32
	ControllerUp bool // this broker has seen a metadata leader
	MetaReady    bool // this broker is the controller and serving
	MetaTerm     uint64
	MetaApplied  uint64
	Topics       int
	Groups       int
	Partitions   []PartitionStatus
	PendingBytes int64
	PeakPending  int64
	Counters     map[string]uint64
}

func (b *Broker) Status() Status {
	s := Status{ID: b.cfg.ID, Controller: b.Controller(), PendingBytes: b.acct.Used(), PeakPending: b.acct.Peak()}
	s.ControllerUp = s.Controller > 0
	s.MetaReady = b.meta.ready()
	if b.meta.node != nil {
		s.MetaTerm, s.MetaApplied = b.meta.node.Term(), b.meta.node.Applied()
	}
	s.Topics, s.Groups = len(b.meta.state.Topics), len(b.meta.state.Groups)
	for _, tp := range b.order {
		s.Partitions = append(s.Partitions, b.parts[tp].Status())
	}
	m := &b.metrics
	s.Counters = map[string]uint64{
		"produce_requests": m.produceRequests, "fetch_requests": m.fetchRequests, "appended_records": m.appendedRecords,
		"appended_bytes": m.appendedBytes, "duplicate_batches": m.duplicates, "shed_requests": m.shed, "throttled_requests": m.throttled,
		"produce_timeouts": m.produceTimeouts, "partition_failures": m.partitionFailures, "corrupt_reads": m.corruptReads,
		"wal_compactions": m.walCompactions, "peer_bad_messages": m.peerBadMessages, "meta_commands": m.metaCommands,
	}
	return s
}

// ---- metadata raft group ----

type metaPend struct {
	term     uint64
	cb       func(Result)
	deadline int64
}

type metaGroup struct {
	b       *Broker
	st      *raft.Storage
	node    *raft.Node
	state   *Meta
	pend    map[uint64]*metaPend
	dirty   bool
	failed  error
	retryAt int64

	curTerm   uint64
	termStart uint64
	lastRole  raft.Role
	recv      []byte
	recvIdx   uint64
}

func newMetaGroup(b *Broker) *metaGroup {
	return &metaGroup{b: b, pend: map[uint64]*metaPend{}}
}

func (g *metaGroup) dir() string { return path.Join(g.b.cfg.Dir, "meta") }

func (g *metaGroup) open() error {
	fsys := g.b.cfg.FS
	st, err := raft.OpenStorage(fsys, path.Join(g.dir(), "raft"), raft.Membership{Voters: append([]int32(nil), g.b.ids...)})
	if err != nil {
		return err
	}
	state := NewMeta(g.b.ids)
	if raw, err := fsys.ReadFile(path.Join(g.dir(), "snapshot.json")); err == nil {
		if m, err := RestoreMeta(raw, g.b.ids); err == nil {
			state = m
		} else {
			st.Close()
			return fmt.Errorf("metadata snapshot unreadable: %w", err)
		}
	}
	cfg := raft.Config{ID: g.b.cfg.ID, ElectionTick: g.b.cfg.ElectionTicks, HeartbeatTick: g.b.cfg.HeartbeatTicks,
		PreVote: true, CheckQuorum: true, Rand: rand.New(rand.NewSource(g.b.cfg.Seed ^ int64(g.b.cfg.ID)*7919 + 17)), Hooks: g}
	node, err := raft.New(cfg, st)
	if err != nil {
		st.Close()
		return err
	}
	g.st, g.node, g.state = st, node, state
	g.curTerm, g.termStart, g.lastRole, g.failed = 0, 0, raft.Follower, nil
	return nil
}

func (g *metaGroup) close() {
	if g.node != nil {
		g.st.Close()
		g.node = nil
	}
}

func (g *metaGroup) failStop(err error) {
	g.b.logf("metadata group failed", "err", err.Error())
	for idx, p := range g.pend {
		if p.cb != nil {
			p.cb(Result{Err: ErrUnavailable})
		}
		delete(g.pend, idx)
	}
	if g.node != nil {
		g.st.Close()
	}
	g.node = nil
	g.failed = err
	g.retryAt = g.b.cfg.Now() + g.b.cfg.RecoveryBackoffMs
}

func (g *metaGroup) step(m raft.Message) {
	if g.node == nil {
		return
	}
	g.node.Step(m)
	g.dirty = true
}

func (g *metaGroup) tick() {
	if g.node == nil {
		if g.failed != nil && g.b.cfg.Now() >= g.retryAt {
			if err := g.open(); err != nil {
				g.retryAt = g.b.cfg.Now() + g.b.cfg.RecoveryBackoffMs
			}
		}
		return
	}
	g.node.Tick()
	g.dirty = true
	now := g.b.cfg.Now()
	for _, idx := range g.pendIdx() {
		if p := g.pend[idx]; p.cb != nil && now > p.deadline {
			cb := p.cb
			p.cb = nil
			cb(Result{Err: ErrTimeout})
		}
	}
}

func (g *metaGroup) pendIdx() []uint64 {
	out := make([]uint64, 0, len(g.pend))
	for i := range g.pend {
		out = append(out, i)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (g *metaGroup) observe() {
	role := g.node.Role()
	if role == raft.Leader && g.curTerm != g.node.Term() {
		g.curTerm = g.node.Term()
		g.termStart = g.node.LastIndex()
		g.b.seen = map[string]int64{}
		g.b.expiring = map[string]bool{}
	}
	if g.lastRole == raft.Leader && role != raft.Leader {
		g.curTerm = 0
		for _, idx := range g.pendIdx() {
			if p := g.pend[idx]; p.cb != nil {
				p.cb(Result{Err: ErrNotController})
			}
			delete(g.pend, idx)
		}
	}
	g.lastRole = role
}

// ready reports whether this broker is the controller and has applied
// everything committed before its term began.
func (g *metaGroup) ready() bool {
	if g.node == nil {
		return false
	}
	g.observe()
	return g.node.Role() == raft.Leader && g.node.Applied() >= g.termStart && g.curTerm == g.node.Term()
}

func (g *metaGroup) propose(cmd *Command, cb func(Result)) {
	if !g.ready() {
		if cb != nil {
			cb(Result{Err: ErrNotController})
		}
		return
	}
	idx, term, err := g.node.Propose(raft.EntryNormal, cmd.Marshal())
	if err != nil {
		if cb != nil {
			cb(Result{Err: ErrNotController})
		}
		return
	}
	g.b.metrics.metaCommands++
	g.dirty = true
	g.pend[idx] = &metaPend{term: term, cb: cb, deadline: g.b.cfg.Now() + g.b.cfg.ProduceTimeoutMs}
}

func (g *metaGroup) pump() {
	g.dirty = false
	if g.node == nil {
		return
	}
	rd, err := g.node.Ready()
	if err != nil {
		g.failStop(err)
		return
	}
	for _, m := range rd.Msgs {
		g.b.sendRaft("meta", m)
	}
	g.observe()
	changed := false
	for _, e := range rd.Committed {
		if e.Type != raft.EntryNormal {
			if e.Index > g.state.Applied {
				g.state.Applied = e.Index
			}
			continue
		}
		cmd, err := UnmarshalCommand(e.Data)
		var res Result
		if err != nil {
			g.b.logf("undecodable metadata command", "index", e.Index, "err", err.Error())
			g.state.Applied = e.Index
			res = Result{Err: ErrInvalidRequest}
		} else {
			before := g.state.Applied
			res = g.state.Apply(e.Index, cmd)
			if g.b.cfg.OnMetaApply != nil && e.Index > before {
				g.b.cfg.OnMetaApply(g.b.cfg.ID, e.Index, cmd, res, g.state)
			}
		}
		if res.Changed {
			changed = true
		}
		if p := g.pend[e.Index]; p != nil {
			delete(g.pend, e.Index)
			if p.term != e.Term {
				res = Result{Err: ErrProposalLost}
			}
			if p.cb != nil {
				p.cb(res)
			}
		}
	}
	if changed {
		g.b.reconcile()
	}
	g.maybeCompact()
}

func (g *metaGroup) maybeCompact() {
	snap := g.st.Snapshot().Index
	app := g.node.Applied()
	if app <= snap || int(app-snap) < g.b.cfg.SnapshotEntries || g.state.Applied < app {
		return
	}
	raw, err := g.state.Snapshot()
	if err != nil {
		return
	}
	if err := vfs.WriteFileAtomic(g.b.cfg.FS, path.Join(g.dir(), "snapshot.json"), raw); err != nil {
		g.failStop(err)
		return
	}
	if err := g.node.CompactTo(app); err != nil {
		g.failStop(err)
	}
}

// SnapshotChunk implements raft.SnapshotHooks for the metadata group. Chunks
// and cursors carry the snapshot index so that an interrupted transfer
// restarts when the leader has taken a newer snapshot meanwhile.
func (g *metaGroup) SnapshotChunk(meta raft.SnapshotMeta, cursor []byte) ([]byte, bool, error) {
	raw, err := g.b.cfg.FS.ReadFile(path.Join(g.dir(), "snapshot.json"))
	if err != nil {
		return nil, false, err
	}
	var head struct {
		Applied uint64 `json:"applied"`
	}
	if err := json.Unmarshal(raw, &head); err != nil || head.Applied != meta.Index {
		return nil, false, errors.New("metadata snapshot does not match raft snapshot")
	}
	off := 0
	if len(cursor) == 12 && binary.BigEndian.Uint64(cursor) == meta.Index {
		off = int(binary.BigEndian.Uint32(cursor[8:]))
	}
	if off > len(raw) {
		off = 0
	}
	end := off + snapChunkBytes
	if end > len(raw) {
		end = len(raw)
	}
	out := make([]byte, 12, 12+end-off)
	binary.BigEndian.PutUint64(out, meta.Index)
	binary.BigEndian.PutUint32(out[8:], uint32(off))
	return append(out, raw[off:end]...), end == len(raw), nil
}

func (g *metaGroup) InstallChunk(meta raft.SnapshotMeta, data []byte, first, done bool) ([]byte, error) {
	if first {
		g.recv, g.recvIdx = nil, meta.Index
	} else if len(data) >= 12 {
		idx := binary.BigEndian.Uint64(data)
		off := int(binary.BigEndian.Uint32(data[8:]))
		if idx != g.recvIdx {
			g.recv, g.recvIdx = nil, idx
		}
		if off == len(g.recv) {
			g.recv = append(g.recv, data[12:]...)
		}
	}
	cur := make([]byte, 12)
	binary.BigEndian.PutUint64(cur, g.recvIdx)
	binary.BigEndian.PutUint32(cur[8:], uint32(len(g.recv)))
	if done {
		m, err := RestoreMeta(g.recv, g.b.ids)
		if err != nil || m.Applied < meta.Index {
			return nil, errors.New("incomplete metadata snapshot")
		}
		if err := vfs.WriteFileAtomic(g.b.cfg.FS, path.Join(g.dir(), "snapshot.json"), g.recv); err != nil {
			return nil, err
		}
		g.state = m
		g.b.metaInstalled()
	}
	return cur, nil
}

func (b *Broker) metaInstalled() { b.reconcileSoon = true }

func wrapBytes(p []byte) []byte {
	w := codec.Writer{}
	w.Bytes(p)
	return w.Buf
}
