package cluster

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"streamforge/internal/codec"
)

// Meta is the replicated cluster metadata: topics, partition assignments,
// consumer groups and committed offsets. It is a deterministic function of the
// sequence of applied commands.
type Meta struct {
	Topics  map[string]*Topic `json:"topics"`
	Groups  map[string]*Group `json:"groups"`
	NextPID int64             `json:"next_pid"`
	Applied uint64            `json:"applied"` // highest replication index applied
	// Brokers is static configuration, not replicated state.
	brokers []int32
}

type Topic struct {
	Name   string      `json:"name"`
	Config TopicConfig `json:"config"`
	Parts  []*PartMeta `json:"parts"`
}

type PartMeta struct {
	Replicas []int32 `json:"replicas"`
	Target   []int32 `json:"target,omitempty"`
	Leader   int32   `json:"leader"`
	Term     uint64  `json:"term"`
}

type Group struct {
	Name       string                 `json:"name"`
	Generation int32                  `json:"generation"`
	Assignor   string                 `json:"assignor"`
	Members    map[string]*Member     `json:"members"`
	Offsets    map[string]OffsetEntry `json:"offsets"`
}

type Member struct {
	ID        string   `json:"id"`
	Topics    []string `json:"topics"`
	SessionMs int64    `json:"session_ms"`
	Assign    []TP     `json:"assign"`
}

type OffsetEntry struct {
	Offset int64 `json:"offset"`
}

func offKey(tp TP) string { return fmt.Sprintf("%s/%d", tp.Topic, tp.Partition) }

func parseOffKey(s string) (TP, bool) {
	i := strings.LastIndexByte(s, '/')
	if i < 0 {
		return TP{}, false
	}
	var p int32
	if _, err := fmt.Sscanf(s[i+1:], "%d", &p); err != nil {
		return TP{}, false
	}
	return TP{s[:i], p}, true
}

// NewMeta returns empty metadata for a cluster with the given broker ids.
func NewMeta(brokers []int32) *Meta {
	return &Meta{Topics: map[string]*Topic{}, Groups: map[string]*Group{}, NextPID: 1, brokers: append([]int32(nil), brokers...)}
}

// Command kinds.
const (
	CmdCreateTopic uint8 = iota + 1
	CmdSetLeader
	CmdReassign
	CmdReassignDone
	CmdJoinGroup
	CmdLeaveGroup
	CmdCommitOffsets
	CmdAllocPID
)

// Command is a metadata mutation. Only the fields relevant to Kind are used.
type Command struct {
	Kind        uint8
	Topic       string
	Config      TopicConfig
	Assignments [][]int32
	Partition   int32
	Leader      int32
	Term        uint64
	Replicas    []int32
	Group       string
	Member      string
	Topics      []string
	SessionMs   int64
	Assignor    string
	Generation  int32
	Offsets     map[TP]int64
}

func writeI32s(w *codec.Writer, v []int32) {
	w.U32(uint32(len(v)))
	for _, x := range v {
		w.I32(x)
	}
}

func readI32s(r *codec.Reader) []int32 {
	n := r.Count(4)
	if n == 0 {
		return nil
	}
	out := make([]int32, n)
	for i := range out {
		out[i] = r.I32()
	}
	return out
}

func (c *Command) Marshal() []byte {
	w := codec.Writer{}
	w.U8(c.Kind)
	w.Str(c.Topic)
	w.I32(c.Config.Partitions)
	w.I32(c.Config.ReplicationFactor)
	w.I64(c.Config.RetentionMs)
	w.I64(c.Config.RetentionBytes)
	w.I64(c.Config.SegmentBytes)
	w.Bool(c.Config.Compact)
	w.I64(c.Config.DeleteRetentionMs)
	w.U32(uint32(len(c.Assignments)))
	for _, a := range c.Assignments {
		writeI32s(&w, a)
	}
	w.I32(c.Partition)
	w.I32(c.Leader)
	w.U64(c.Term)
	writeI32s(&w, c.Replicas)
	w.Str(c.Group)
	w.Str(c.Member)
	w.U32(uint32(len(c.Topics)))
	for _, t := range c.Topics {
		w.Str(t)
	}
	w.I64(c.SessionMs)
	w.Str(c.Assignor)
	w.I32(c.Generation)
	keys := make([]TP, 0, len(c.Offsets))
	for tp := range c.Offsets {
		keys = append(keys, tp)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Topic != keys[j].Topic {
			return keys[i].Topic < keys[j].Topic
		}
		return keys[i].Partition < keys[j].Partition
	})
	w.U32(uint32(len(keys)))
	for _, tp := range keys {
		w.Str(tp.Topic)
		w.I32(tp.Partition)
		w.I64(c.Offsets[tp])
	}
	return w.Buf
}

func UnmarshalCommand(b []byte) (*Command, error) {
	r := codec.NewReader(b)
	c := &Command{}
	c.Kind = r.U8()
	c.Topic = r.Str()
	c.Config = TopicConfig{Partitions: r.I32(), ReplicationFactor: r.I32(), RetentionMs: r.I64(), RetentionBytes: r.I64(),
		SegmentBytes: r.I64(), Compact: r.Bool(), DeleteRetentionMs: r.I64()}
	for i, n := 0, r.Count(4); i < n; i++ {
		c.Assignments = append(c.Assignments, readI32s(r))
	}
	c.Partition = r.I32()
	c.Leader = r.I32()
	c.Term = r.U64()
	c.Replicas = readI32s(r)
	c.Group = r.Str()
	c.Member = r.Str()
	for i, n := 0, r.Count(4); i < n; i++ {
		c.Topics = append(c.Topics, r.Str())
	}
	c.SessionMs = r.I64()
	c.Assignor = r.Str()
	c.Generation = r.I32()
	if n := r.Count(16); n > 0 {
		c.Offsets = map[TP]int64{}
		for i := 0; i < n; i++ {
			tp := TP{r.Str(), r.I32()}
			c.Offsets[tp] = r.I64()
		}
	}
	if err := r.Done(); err != nil {
		return nil, err
	}
	if c.Kind < CmdCreateTopic || c.Kind > CmdAllocPID {
		return nil, fmt.Errorf("meta: unknown command kind %d", c.Kind)
	}
	return c, nil
}

// Result is what applying a command produced.
type Result struct {
	Err        ErrCode
	Member     string
	Generation int32
	Assignment []TP
	PID        int64
	Changed    bool
}

func (m *Meta) isBroker(id int32) bool {
	for _, b := range m.brokers {
		if b == id {
			return true
		}
	}
	return false
}

func sameSet(a, b []int32) bool {
	if len(a) != len(b) {
		return false
	}
	x := append([]int32(nil), a...)
	y := append([]int32(nil), b...)
	sort.Slice(x, func(i, j int) bool { return x[i] < x[j] })
	sort.Slice(y, func(i, j int) bool { return y[i] < y[j] })
	for i := range x {
		if x[i] != y[i] {
			return false
		}
	}
	return true
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Apply executes a command. index is the replication index (used to skip
// replays after a restart).
func (m *Meta) Apply(index uint64, c *Command) Result {
	if index <= m.Applied {
		return Result{Err: ErrNone}
	}
	m.Applied = index
	switch c.Kind {
	case CmdCreateTopic:
		return m.createTopic(c)
	case CmdSetLeader:
		t := m.Topics[c.Topic]
		if t == nil || c.Partition < 0 || int(c.Partition) >= len(t.Parts) {
			return Result{Err: ErrUnknownPartition}
		}
		p := t.Parts[c.Partition]
		if c.Term > p.Term || (c.Term == p.Term && c.Leader == p.Leader) {
			p.Leader, p.Term = c.Leader, c.Term
			return Result{Changed: true}
		}
		return Result{}
	case CmdReassign:
		t := m.Topics[c.Topic]
		if t == nil || c.Partition < 0 || int(c.Partition) >= len(t.Parts) {
			return Result{Err: ErrUnknownPartition}
		}
		if len(c.Replicas) == 0 || !uniqueBrokers(m, c.Replicas) {
			return Result{Err: ErrInvalidReplication}
		}
		p := t.Parts[c.Partition]
		if p.Target != nil {
			// The group's Raft membership is already part-way between Replicas and
			// Target. Replacing or cancelling the target now would leave members
			// that are in neither set, and their replicas would be deleted while
			// the group still counts them, orphaning the partition. One
			// reassignment per partition at a time.
			if sameSet(p.Target, c.Replicas) {
				return Result{}
			}
			return Result{Err: ErrInProgress}
		}
		if sameSet(p.Replicas, c.Replicas) {
			return Result{}
		}
		p.Target = append([]int32(nil), c.Replicas...)
		return Result{Changed: true}
	case CmdReassignDone:
		t := m.Topics[c.Topic]
		if t == nil || c.Partition < 0 || int(c.Partition) >= len(t.Parts) {
			return Result{Err: ErrUnknownPartition}
		}
		p := t.Parts[c.Partition]
		if p.Target != nil && sameSet(p.Target, c.Replicas) {
			p.Replicas, p.Target = append([]int32(nil), c.Replicas...), nil
			return Result{Changed: true}
		}
		return Result{}
	case CmdJoinGroup:
		return m.joinGroup(c)
	case CmdLeaveGroup:
		g := m.Groups[c.Group]
		if g == nil || g.Members[c.Member] == nil {
			return Result{Err: ErrUnknownMember}
		}
		delete(g.Members, c.Member)
		m.rebalance(g)
		return Result{Generation: g.Generation, Changed: true}
	case CmdCommitOffsets:
		return m.commitOffsets(c)
	case CmdAllocPID:
		id := m.NextPID
		m.NextPID++
		return Result{PID: id}
	}
	return Result{Err: ErrInvalidRequest}
}

func uniqueBrokers(m *Meta, ids []int32) bool {
	seen := map[int32]bool{}
	for _, id := range ids {
		if seen[id] || !m.isBroker(id) {
			return false
		}
		seen[id] = true
	}
	return true
}

func (m *Meta) createTopic(c *Command) Result {
	if !ValidTopicName(c.Topic) {
		return Result{Err: ErrInvalidRequest}
	}
	if m.Topics[c.Topic] != nil {
		return Result{Err: ErrTopicExists}
	}
	cfg := c.Config
	if cfg.Partitions < 1 || cfg.Partitions > 4096 || len(c.Assignments) != int(cfg.Partitions) {
		return Result{Err: ErrInvalidRequest}
	}
	t := &Topic{Name: c.Topic, Config: cfg}
	for _, reps := range c.Assignments {
		if len(reps) == 0 || !uniqueBrokers(m, reps) {
			return Result{Err: ErrInvalidReplication}
		}
		t.Parts = append(t.Parts, &PartMeta{Replicas: append([]int32(nil), reps...), Leader: -1})
	}
	m.Topics[c.Topic] = t
	// Groups subscribed to this topic must see the new partitions.
	for _, g := range m.Groups {
		for _, mem := range g.Members {
			if subscribed(mem.Topics, c.Topic) {
				m.rebalance(g)
				break
			}
		}
	}
	return Result{Changed: true}
}

func (m *Meta) partitionCounts() map[string]int32 {
	out := make(map[string]int32, len(m.Topics))
	for n, t := range m.Topics {
		out[n] = int32(len(t.Parts))
	}
	return out
}

func (m *Meta) rebalance(g *Group) {
	in := AssignInput{Members: map[string][]string{}, Partitions: m.partitionCounts(), Previous: map[string][]TP{}}
	for id, mem := range g.Members {
		in.Members[id] = mem.Topics
		in.Previous[id] = mem.Assign
	}
	res := Assign(g.Assignor, in)
	for id, mem := range g.Members {
		mem.Assign = res[id]
	}
	g.Generation++
}

func (m *Meta) joinGroup(c *Command) Result {
	if c.Group == "" || c.Member == "" {
		return Result{Err: ErrInvalidRequest}
	}
	g := m.Groups[c.Group]
	if g == nil {
		as := c.Assignor
		if as != "range" && as != "roundrobin" {
			as = "sticky"
		}
		g = &Group{Name: c.Group, Assignor: as, Members: map[string]*Member{}, Offsets: map[string]OffsetEntry{}}
		m.Groups[c.Group] = g
	}
	topics := append([]string(nil), c.Topics...)
	sort.Strings(topics)
	mem := g.Members[c.Member]
	changed := false
	if mem == nil {
		mem = &Member{ID: c.Member}
		g.Members[c.Member] = mem
		changed = true
	}
	if !sameStrings(mem.Topics, topics) {
		mem.Topics = topics
		changed = true
	}
	mem.SessionMs = c.SessionMs
	if changed {
		m.rebalance(g)
	}
	return Result{Member: c.Member, Generation: g.Generation, Assignment: append([]TP(nil), mem.Assign...), Changed: changed}
}

func (m *Meta) commitOffsets(c *Command) Result {
	g := m.Groups[c.Group]
	if c.Generation >= 0 {
		if g == nil {
			return Result{Err: ErrUnknownMember}
		}
		mem := g.Members[c.Member]
		if mem == nil {
			return Result{Err: ErrUnknownMember}
		}
		if c.Generation != g.Generation {
			return Result{Err: ErrIllegalGeneration, Generation: g.Generation}
		}
		for tp := range c.Offsets {
			ok := false
			for _, a := range mem.Assign {
				if a == tp {
					ok = true
					break
				}
			}
			if !ok {
				return Result{Err: ErrNotAssigned, Generation: g.Generation}
			}
		}
	}
	if g == nil {
		g = &Group{Name: c.Group, Assignor: "sticky", Members: map[string]*Member{}, Offsets: map[string]OffsetEntry{}}
		m.Groups[c.Group] = g
	}
	for tp, off := range c.Offsets {
		if t := m.Topics[tp.Topic]; t == nil || tp.Partition < 0 || int(tp.Partition) >= len(t.Parts) || off < 0 {
			return Result{Err: ErrInvalidRequest}
		}
	}
	for tp, off := range c.Offsets {
		g.Offsets[offKey(tp)] = OffsetEntry{Offset: off}
	}
	return Result{Generation: g.Generation}
}

// Snapshot serialises the state.
func (m *Meta) Snapshot() ([]byte, error) { return json.Marshal(m) }

// RestoreMeta parses a snapshot.
func RestoreMeta(b []byte, brokers []int32) (*Meta, error) {
	m := &Meta{}
	if err := json.Unmarshal(b, m); err != nil {
		return nil, err
	}
	if m.Topics == nil {
		m.Topics = map[string]*Topic{}
	}
	if m.Groups == nil {
		m.Groups = map[string]*Group{}
	}
	for _, g := range m.Groups {
		if g.Members == nil {
			g.Members = map[string]*Member{}
		}
		if g.Offsets == nil {
			g.Offsets = map[string]OffsetEntry{}
		}
	}
	m.brokers = append([]int32(nil), brokers...)
	return m, nil
}

// PlaceReplicas picks replica sets for a new topic over the candidate brokers,
// spreading load by the current replica count per broker.
func (m *Meta) PlaceReplicas(candidates []int32, partitions, rf int) ([][]int32, bool) {
	if rf < 1 || rf > len(candidates) {
		return nil, false
	}
	load := map[int32]int{}
	for _, t := range m.Topics {
		for _, p := range t.Parts {
			for _, r := range p.Replicas {
				load[r]++
			}
		}
	}
	cands := append([]int32(nil), candidates...)
	sort.Slice(cands, func(i, j int) bool { return cands[i] < cands[j] })
	out := make([][]int32, partitions)
	for p := 0; p < partitions; p++ {
		sort.SliceStable(cands, func(i, j int) bool {
			if load[cands[i]] != load[cands[j]] {
				return load[cands[i]] < load[cands[j]]
			}
			return cands[i] < cands[j]
		})
		reps := append([]int32(nil), cands[:rf]...)
		for _, r := range reps {
			load[r]++
		}
		out[p] = reps
	}
	return out, true
}
