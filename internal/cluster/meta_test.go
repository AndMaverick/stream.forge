package cluster

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"
)

func newMeta() *Meta { return NewMeta([]int32{1, 2, 3, 4}) }

type applier struct {
	t *testing.T
	m *Meta
	i uint64
}

func (a *applier) do(c *Command) Result {
	a.i++
	// Every command must survive the wire encoding.
	back, err := UnmarshalCommand(c.Marshal())
	if err != nil {
		a.t.Fatalf("command %+v does not round trip: %v", c, err)
	}
	if string(back.Marshal()) != string(c.Marshal()) {
		a.t.Fatalf("round trip changed the command:\n got %+v\nwant %+v", back, c)
	}
	return a.m.Apply(a.i, back)
}

func TestCommandRoundTripAndRejection(t *testing.T) {
	c := &Command{Kind: CmdCommitOffsets, Topic: "t", Config: TopicConfig{Partitions: 3, ReplicationFactor: 2, RetentionMs: 5, RetentionBytes: 6, SegmentBytes: 7, Compact: true, DeleteRetentionMs: 8},
		Assignments: [][]int32{{1, 2}, {3}}, Partition: 2, Leader: 3, Term: 9, Replicas: []int32{4, 5}, Group: "g", Member: "m", Topics: []string{"a", "b"},
		SessionMs: 10, Assignor: "range", Generation: -1, Offsets: map[TP]int64{{"a", 1}: 5, {"b", 0}: 6}}
	back, err := UnmarshalCommand(c.Marshal())
	if err != nil || !reflect.DeepEqual(back, c) {
		t.Fatalf("round trip: %v\n%+v\n%+v", err, back, c)
	}
	raw := c.Marshal()
	for n := 0; n < len(raw); n++ {
		if _, err := UnmarshalCommand(raw[:n]); err == nil {
			t.Fatalf("truncation to %d bytes accepted", n)
		}
	}
	if _, err := UnmarshalCommand(append(append([]byte(nil), raw...), 0)); err == nil {
		t.Fatal("trailing byte accepted")
	}
	bad := (&Command{Kind: 99}).Marshal()
	if _, err := UnmarshalCommand(bad); err == nil {
		t.Fatal("unknown kind accepted")
	}
	// Marshalling is canonical: the order of map entries must not matter.
	for i := 0; i < 20; i++ {
		if string((&Command{Kind: CmdCommitOffsets, Offsets: c.Offsets}).Marshal()) != string((&Command{Kind: CmdCommitOffsets, Offsets: c.Offsets}).Marshal()) {
			t.Fatal("nondeterministic encoding")
		}
	}
}

func FuzzUnmarshalCommand(f *testing.F) {
	f.Add((&Command{Kind: CmdJoinGroup, Group: "g", Member: "m", Topics: []string{"x"}}).Marshal())
	f.Add((&Command{Kind: CmdCreateTopic, Topic: "t", Config: TopicConfig{Partitions: 1}, Assignments: [][]int32{{1}}}).Marshal())
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		c, err := UnmarshalCommand(b)
		if err != nil {
			return
		}
		// A command that decodes must apply without panicking and re-encode to
		// something that decodes to the same command.
		m := newMeta()
		m.Apply(1, c)
		if again, err := UnmarshalCommand(c.Marshal()); err != nil || !reflect.DeepEqual(again, c) {
			t.Fatalf("re-encode mismatch: %v", err)
		}
	})
}

func TestCreateTopicRules(t *testing.T) {
	a := &applier{t: t, m: newMeta()}
	ok := &Command{Kind: CmdCreateTopic, Topic: "t", Config: TopicConfig{Partitions: 2, ReplicationFactor: 2}, Assignments: [][]int32{{1, 2}, {3, 4}}}
	if r := a.do(ok); r.Err != ErrNone || !r.Changed {
		t.Fatal(r)
	}
	for name, c := range map[string]*Command{
		"duplicate":        ok,
		"bad name":         {Kind: CmdCreateTopic, Topic: "a b", Config: TopicConfig{Partitions: 1}, Assignments: [][]int32{{1}}},
		"zero partitions":  {Kind: CmdCreateTopic, Topic: "z", Config: TopicConfig{Partitions: 0}},
		"too many":         {Kind: CmdCreateTopic, Topic: "z", Config: TopicConfig{Partitions: 5000}},
		"count mismatch":   {Kind: CmdCreateTopic, Topic: "z", Config: TopicConfig{Partitions: 2}, Assignments: [][]int32{{1}}},
		"unknown broker":   {Kind: CmdCreateTopic, Topic: "z", Config: TopicConfig{Partitions: 1}, Assignments: [][]int32{{9}}},
		"duplicate broker": {Kind: CmdCreateTopic, Topic: "z", Config: TopicConfig{Partitions: 1}, Assignments: [][]int32{{1, 1}}},
		"empty replicas":   {Kind: CmdCreateTopic, Topic: "z", Config: TopicConfig{Partitions: 1}, Assignments: [][]int32{{}}},
	} {
		if r := a.do(c); r.Err == ErrNone {
			t.Errorf("%s accepted", name)
		}
	}
	if len(a.m.Topics) != 1 {
		t.Fatalf("rejected commands changed state: %v", a.m.Topics)
	}
}

func TestSetLeaderOnlyMovesForward(t *testing.T) {
	a := &applier{t: t, m: newMeta()}
	a.do(&Command{Kind: CmdCreateTopic, Topic: "t", Config: TopicConfig{Partitions: 1}, Assignments: [][]int32{{1, 2, 3}}})
	set := func(leader int32, term uint64) Result {
		return a.do(&Command{Kind: CmdSetLeader, Topic: "t", Partition: 0, Leader: leader, Term: term})
	}
	pm := a.m.Topics["t"].Parts[0]
	if r := set(2, 5); !r.Changed || pm.Leader != 2 || pm.Term != 5 {
		t.Fatal("first leader")
	}
	if r := set(3, 4); r.Changed || pm.Leader != 2 {
		t.Fatal("older term must not displace the leader")
	}
	if r := set(3, 5); r.Changed || pm.Leader != 2 {
		t.Fatal("same term, other leader must not displace")
	}
	if r := set(2, 5); !r.Changed {
		t.Fatal("same leader same term is accepted")
	}
	if r := set(3, 6); !r.Changed || pm.Leader != 3 {
		t.Fatal("newer term")
	}
	if r := a.do(&Command{Kind: CmdSetLeader, Topic: "ghost"}); r.Err != ErrUnknownPartition {
		t.Fatal(r)
	}
	if r := a.do(&Command{Kind: CmdSetLeader, Topic: "t", Partition: 4}); r.Err != ErrUnknownPartition {
		t.Fatal(r)
	}
}

func TestReassignRules(t *testing.T) {
	a := &applier{t: t, m: newMeta()}
	a.do(&Command{Kind: CmdCreateTopic, Topic: "t", Config: TopicConfig{Partitions: 1}, Assignments: [][]int32{{1, 2, 3}}})
	re := func(reps ...int32) Result {
		return a.do(&Command{Kind: CmdReassign, Topic: "t", Partition: 0, Replicas: reps})
	}
	pm := a.m.Topics["t"].Parts[0]
	if r := re(); r.Err != ErrInvalidReplication {
		t.Fatal(r)
	}
	if r := re(1, 9); r.Err != ErrInvalidReplication {
		t.Fatal(r)
	}
	if r := re(3, 2, 1); r.Err != ErrNone || pm.Target != nil {
		t.Fatalf("reassigning to the same set is a no-op: %+v", pm)
	}
	if r := re(2, 3, 4); r.Err != ErrNone || !reflect.DeepEqual(pm.Target, []int32{2, 3, 4}) {
		t.Fatalf("target: %+v %+v", r, pm)
	}
	if r := re(4, 3, 2); r.Err != ErrNone || r.Changed {
		t.Fatalf("same target again must be idempotent: %+v", r)
	}
	if r := re(1, 2, 3); r.Err != ErrInProgress {
		t.Fatalf("cancelling mid-flight must be refused: %+v", r)
	}
	if r := re(1, 2, 4); r.Err != ErrInProgress {
		t.Fatalf("replacing mid-flight must be refused: %+v", r)
	}
	done := func(reps ...int32) Result {
		return a.do(&Command{Kind: CmdReassignDone, Topic: "t", Partition: 0, Replicas: reps})
	}
	if r := done(1, 2, 3); r.Changed || pm.Target == nil {
		t.Fatal("a stale completion report must be ignored")
	}
	if r := done(4, 3, 2); !r.Changed || pm.Target != nil || !reflect.DeepEqual(sorted32(pm.Replicas), []int32{2, 3, 4}) {
		t.Fatalf("completion: %+v", pm)
	}
	if r := done(4, 3, 2); r.Changed {
		t.Fatal("completion is idempotent")
	}
	if r := a.do(&Command{Kind: CmdReassign, Topic: "t", Partition: 3, Replicas: []int32{1}}); r.Err != ErrUnknownPartition {
		t.Fatal(r)
	}
	if r := a.do(&Command{Kind: CmdReassignDone, Topic: "ghost"}); r.Err != ErrUnknownPartition {
		t.Fatal(r)
	}
}

func sorted32(s []int32) []int32 {
	out := append([]int32(nil), s...)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func TestGroupJoinLeaveAndCommitRules(t *testing.T) {
	a := &applier{t: t, m: newMeta()}
	a.do(&Command{Kind: CmdCreateTopic, Topic: "t", Config: TopicConfig{Partitions: 4}, Assignments: [][]int32{{1}, {2}, {3}, {4}}})
	join := func(member string, topics ...string) Result {
		return a.do(&Command{Kind: CmdJoinGroup, Group: "g", Member: member, Topics: topics, SessionMs: 1000, Assignor: "sticky"})
	}
	if r := a.do(&Command{Kind: CmdJoinGroup, Group: "", Member: "m"}); r.Err != ErrInvalidRequest {
		t.Fatal(r)
	}
	r1 := join("m1", "t")
	if r1.Generation != 1 || len(r1.Assignment) != 4 || !r1.Changed {
		t.Fatalf("%+v", r1)
	}
	if r := join("m1", "t"); r.Changed || r.Generation != 1 {
		t.Fatalf("rejoin with unchanged subscription must not rebalance: %+v", r)
	}
	r2 := join("m2", "t")
	if r2.Generation != 2 || len(r2.Assignment) != 2 {
		t.Fatalf("%+v", r2)
	}
	g := a.m.Groups["g"]
	if len(g.Members["m1"].Assign) != 2 {
		t.Fatalf("m1 should have shrunk to 2: %v", g.Members["m1"].Assign)
	}
	commit := func(member string, gen int32, offs map[TP]int64) Result {
		return a.do(&Command{Kind: CmdCommitOffsets, Group: "g", Member: member, Generation: gen, Offsets: offs})
	}
	own := g.Members["m1"].Assign[0]
	foreign := g.Members["m2"].Assign[0]
	if r := commit("m1", 2, map[TP]int64{own: 7}); r.Err != ErrNone || g.Offsets[offKey(own)].Offset != 7 {
		t.Fatal(r)
	}
	if r := commit("m1", 1, map[TP]int64{own: 8}); r.Err != ErrIllegalGeneration || g.Offsets[offKey(own)].Offset != 7 {
		t.Fatalf("stale generation: %+v", r)
	}
	if r := commit("m1", 2, map[TP]int64{foreign: 8}); r.Err != ErrNotAssigned {
		t.Fatalf("foreign partition: %+v", r)
	}
	if r := commit("ghost", 2, map[TP]int64{own: 8}); r.Err != ErrUnknownMember {
		t.Fatalf("unknown member: %+v", r)
	}
	if r := commit("m1", 2, map[TP]int64{own: -5}); r.Err != ErrInvalidRequest {
		t.Fatalf("negative offset: %+v", r)
	}
	if r := commit("m1", 2, map[TP]int64{{Topic: "x", Partition: 0}: 1}); r.Err == ErrNone {
		t.Fatal("unknown topic")
	}
	if r := a.do(&Command{Kind: CmdCommitOffsets, Group: "other", Member: "m", Generation: 1, Offsets: map[TP]int64{own: 1}}); r.Err != ErrUnknownMember {
		t.Fatalf("generation-tagged commit to unknown group: %+v", r)
	}
	// A standalone commit may create the group record and bypasses fencing.
	if r := a.do(&Command{Kind: CmdCommitOffsets, Group: "solo", Generation: -1, Offsets: map[TP]int64{own: 3}}); r.Err != ErrNone || a.m.Groups["solo"].Offsets[offKey(own)].Offset != 3 {
		t.Fatalf("standalone: %+v", r)
	}
	// Changing the subscription rebalances.
	if r := join("m2", "t", "u"); !r.Changed || r.Generation != 3 {
		t.Fatalf("%+v", r)
	}
	a.do(&Command{Kind: CmdLeaveGroup, Group: "g", Member: "m2"})
	if g.Generation != 4 || len(g.Members["m1"].Assign) != 4 {
		t.Fatalf("after leave: gen %d assign %v", g.Generation, g.Members["m1"].Assign)
	}
	if r := a.do(&Command{Kind: CmdLeaveGroup, Group: "g", Member: "m2"}); r.Err != ErrUnknownMember {
		t.Fatal(r)
	}
	if r := a.do(&Command{Kind: CmdLeaveGroup, Group: "nogroup", Member: "m2"}); r.Err != ErrUnknownMember {
		t.Fatal(r)
	}
	// Committed offsets outlive an empty group.
	a.do(&Command{Kind: CmdLeaveGroup, Group: "g", Member: "m1"})
	if len(a.m.Groups["g"].Members) != 0 || a.m.Groups["g"].Offsets[offKey(own)].Offset != 7 {
		t.Fatal("offsets must survive the last member leaving")
	}
	for _, as := range []string{"range", "roundrobin", "weird"} {
		b := &applier{t: t, m: newMeta()}
		b.do(&Command{Kind: CmdCreateTopic, Topic: "t", Config: TopicConfig{Partitions: 2}, Assignments: [][]int32{{1}, {2}}})
		b.do(&Command{Kind: CmdJoinGroup, Group: "g", Member: "m", Topics: []string{"t"}, Assignor: as})
		want := as
		if as == "weird" {
			want = "sticky"
		}
		if b.m.Groups["g"].Assignor != want {
			t.Fatalf("assignor %q stored as %q", as, b.m.Groups["g"].Assignor)
		}
	}
}

func TestProducerIDsAreUniqueAndSurviveSnapshot(t *testing.T) {
	a := &applier{t: t, m: newMeta()}
	seen := map[int64]bool{}
	for i := 0; i < 10; i++ {
		r := a.do(&Command{Kind: CmdAllocPID})
		if r.PID <= 0 || seen[r.PID] {
			t.Fatalf("pid %d", r.PID)
		}
		seen[r.PID] = true
	}
	raw, err := a.m.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	m2, err := RestoreMeta(raw, []int32{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	if r := m2.Apply(a.m.Applied+1, &Command{Kind: CmdAllocPID}); seen[r.PID] || r.PID == 0 {
		t.Fatalf("restored state re-issued pid %d", r.PID)
	}
	if _, err := RestoreMeta([]byte("{bad"), nil); err == nil {
		t.Fatal("garbage snapshot accepted")
	}
	empty, err := RestoreMeta([]byte("{}"), []int32{1})
	if err != nil || empty.Topics == nil || empty.Groups == nil {
		t.Fatal("empty snapshot must yield usable maps")
	}
}

func TestApplyIsIdempotentPerIndex(t *testing.T) {
	m := newMeta()
	c := &Command{Kind: CmdAllocPID}
	if r := m.Apply(5, c); r.PID != 1 {
		t.Fatal(r)
	}
	if r := m.Apply(5, c); r.PID != 0 || m.NextPID != 2 {
		t.Fatal("replaying an applied index must not run the command again")
	}
	if r := m.Apply(4, c); m.NextPID != 2 || r.PID != 0 {
		t.Fatal("an older index must be ignored")
	}
	if r := m.Apply(6, &Command{Kind: 99}); r.Err != ErrInvalidRequest {
		t.Fatalf("unknown kind: %+v", r)
	}
}

func TestPlaceReplicasBalancesAndRejects(t *testing.T) {
	m := newMeta()
	if _, ok := m.PlaceReplicas([]int32{1, 2}, 1, 3); ok {
		t.Fatal("rf above candidates accepted")
	}
	if _, ok := m.PlaceReplicas([]int32{1, 2}, 1, 0); ok {
		t.Fatal("rf 0 accepted")
	}
	got, ok := m.PlaceReplicas([]int32{4, 3, 2, 1}, 8, 2)
	if !ok || len(got) != 8 {
		t.Fatal(got, ok)
	}
	load := map[int32]int{}
	for _, reps := range got {
		if len(reps) != 2 || reps[0] == reps[1] {
			t.Fatalf("replicas %v", reps)
		}
		for _, r := range reps {
			load[r]++
		}
	}
	for b, n := range load {
		if n != 4 {
			t.Fatalf("broker %d hosts %d replicas, want 4: %v", b, n, load)
		}
	}
	// Existing load is taken into account.
	a := &applier{t: t, m: newMeta()}
	a.do(&Command{Kind: CmdCreateTopic, Topic: "t", Config: TopicConfig{Partitions: 2}, Assignments: [][]int32{{1}, {1}}})
	next, _ := a.m.PlaceReplicas([]int32{1, 2, 3, 4}, 3, 1)
	for _, reps := range next {
		if reps[0] == 1 {
			t.Fatalf("loaded broker chosen: %v", next)
		}
	}
}

func TestParseOffsetKey(t *testing.T) {
	for _, tp := range []TP{{"a", 0}, {"a/b", 12}, {"x.y-z", 3}} {
		got, ok := parseOffKey(offKey(tp))
		if !ok || got != tp {
			t.Fatalf("%v -> %v %v", tp, got, ok)
		}
	}
	for _, s := range []string{"", "nopartition", "a/x"} {
		if _, ok := parseOffKey(s); ok {
			t.Fatalf("%q parsed", s)
		}
	}
}

// Random command sequences must keep the metadata internally consistent and
// every replay of the same sequence must give the same state.
func TestMetaRandomSequencesAreDeterministicAndConsistent(t *testing.T) {
	for seed := int64(0); seed < 40; seed++ {
		r := rand.New(rand.NewSource(seed))
		var cmds []*Command
		for i := 0; i < 200; i++ {
			g := fmt.Sprintf("g%d", r.Intn(2))
			m := fmt.Sprintf("m%d", r.Intn(4))
			topic := fmt.Sprintf("t%d", r.Intn(3))
			switch r.Intn(7) {
			case 0:
				cmds = append(cmds, &Command{Kind: CmdCreateTopic, Topic: topic, Config: TopicConfig{Partitions: int32(1 + r.Intn(4))}, Assignments: nil})
				c := cmds[len(cmds)-1]
				for p := int32(0); p < c.Config.Partitions; p++ {
					c.Assignments = append(c.Assignments, []int32{int32(1 + r.Intn(4))})
				}
			case 1, 2:
				cmds = append(cmds, &Command{Kind: CmdJoinGroup, Group: g, Member: m, Topics: []string{topic, "t0"}[:1+r.Intn(2)], SessionMs: 100, Assignor: []string{"sticky", "range", "roundrobin"}[r.Intn(3)]})
			case 3:
				cmds = append(cmds, &Command{Kind: CmdLeaveGroup, Group: g, Member: m})
			case 4:
				cmds = append(cmds, &Command{Kind: CmdCommitOffsets, Group: g, Member: m, Generation: int32(r.Intn(6)) - 1, Offsets: map[TP]int64{{topic, int32(r.Intn(4))}: int64(r.Intn(100))}})
			case 5:
				cmds = append(cmds, &Command{Kind: CmdReassign, Topic: topic, Partition: int32(r.Intn(4)), Replicas: []int32{int32(1 + r.Intn(4))}})
			case 6:
				cmds = append(cmds, &Command{Kind: CmdSetLeader, Topic: topic, Partition: int32(r.Intn(4)), Leader: int32(1 + r.Intn(4)), Term: uint64(r.Intn(8))})
			}
		}
		run := func() []byte {
			m := newMeta()
			for i, c := range cmds {
				m.Apply(uint64(i+1), c)
				for _, g := range m.Groups {
					seen := map[TP]string{}
					for id, mem := range g.Members {
						for _, tp := range mem.Assign {
							if o, dup := seen[tp]; dup {
								t.Fatalf("seed %d: %v owned by %s and %s", seed, tp, o, id)
							}
							seen[tp] = id
						}
					}
				}
			}
			raw, _ := m.Snapshot()
			return raw
		}
		if string(run()) != string(run()) {
			t.Fatalf("seed %d: replay produced a different state", seed)
		}
	}
}
