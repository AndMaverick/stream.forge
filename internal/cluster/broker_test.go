package cluster_test

import (
	"fmt"
	"testing"

	"streamforge/internal/cluster"
	"streamforge/internal/record"
	"streamforge/internal/sim"
	"streamforge/internal/vfs"
)

// env is a simulated cluster with synchronous helpers for directed tests.
type env struct {
	t *testing.T
	c *sim.Cluster
}

func newEnv(t *testing.T, seed int64, n int, mod func(*cluster.Config)) *env {
	t.Helper()
	cfg := cluster.Config{SnapshotEntries: 30, SnapshotBytes: 1 << 20}
	if mod != nil {
		mod(&cfg)
	}
	e := &env{t: t, c: sim.NewCluster(seed, n, cfg)}
	e.c.Run(3000)
	if e.c.Controller() == nil {
		t.Fatal("no controller elected")
	}
	return e
}

func (e *env) topic(name string, parts, rf int32, mod func(*cluster.TopicConfig)) {
	e.t.Helper()
	cfg := cluster.TopicConfig{Partitions: parts, ReplicationFactor: rf, SegmentBytes: 4096}
	if mod != nil {
		mod(&cfg)
	}
	if !e.c.CreateTopicSync(name, cfg, 20000) {
		e.t.Fatalf("create topic %s failed", name)
	}
	if !e.c.WaitLeaders(name, 30000) {
		e.t.Fatalf("no leaders for %s", name)
	}
}

func (e *env) leader(topic string, part int32) *sim.Node {
	e.t.Helper()
	if !e.c.RunUntil(20000, func() bool { return e.c.PartitionLeader(topic, part) != nil }) {
		e.t.Fatalf("no leader for %s/%d", topic, part)
	}
	return e.c.PartitionLeader(topic, part)
}

func vals(vs ...string) []byte { return sim.ValueBatch(vs...) }

func idemBatch(pid int64, seq int32, vs ...string) []byte {
	recs := make([]record.Record, len(vs))
	for i, v := range vs {
		recs[i] = record.Record{Value: []byte(v)}
	}
	b := record.NewBatch(recs, record.None)
	b.ProducerID, b.BaseSeq = pid, seq
	raw, err := record.Encode(b)
	if err != nil {
		panic(err)
	}
	return raw
}

func (e *env) produce(to int32, req cluster.ProduceReq) cluster.ProduceResp {
	e.t.Helper()
	var r cluster.ProduceResp
	if !e.c.Do(to, 20000, func(b *cluster.Broker, done func()) {
		b.Produce(req, func(x cluster.ProduceResp) { r = x; done() })
	}) {
		e.t.Fatalf("produce to %d did not complete", to)
	}
	return r
}

func (e *env) produceAll(topic string, part int32, batch []byte) cluster.ProduceResp {
	e.t.Helper()
	var r cluster.ProduceResp
	for try := 0; try < 50; try++ {
		lead := e.leader(topic, part)
		r = e.produce(lead.ID, cluster.ProduceReq{Topic: topic, Partition: part, Batch: batch, Acks: cluster.AcksAll, ClientID: "t"})
		if r.Err == cluster.ErrNone || !r.Err.Retriable() {
			return r
		}
		e.c.Run(100)
	}
	return r
}

func (e *env) fetch(to int32, req cluster.FetchReq) cluster.FetchResp {
	e.t.Helper()
	var r cluster.FetchResp
	if !e.c.Do(to, 20000, func(b *cluster.Broker, done func()) {
		b.Fetch(req, func(x cluster.FetchResp) { r = x; done() })
	}) {
		e.t.Fatalf("fetch from %d did not complete", to)
	}
	return r
}

// readAll returns every record value visible on the partition leader.
func (e *env) readAll(topic string, part int32) (values []string, offsets []int64) {
	e.t.Helper()
	off := int64(0)
	for {
		lead := e.leader(topic, part)
		r := e.fetch(lead.ID, cluster.FetchReq{Topic: topic, Partition: part, Offset: off, MaxBytes: 1 << 20})
		if r.Err != cluster.ErrNone {
			if r.Err.Retriable() {
				e.c.Run(100)
				continue
			}
			e.t.Fatalf("fetch %s/%d at %d: %v", topic, part, off, r.Err)
		}
		if len(r.Batches) == 0 {
			return
		}
		data := r.Batches
		for len(data) > 0 {
			b, n, err := record.Decode(data)
			if err != nil {
				e.t.Fatalf("decode: %v", err)
			}
			data = data[n:]
			for _, rec := range b.Records {
				if rec.Offset >= off {
					values = append(values, string(rec.Value))
					offsets = append(offsets, rec.Offset)
				}
			}
		}
		off = r.NextOffset
	}
}

func TestProduceValidation(t *testing.T) {
	e := newEnv(t, 11, 3, func(c *cluster.Config) { c.MaxBatchBytes = 2000 })
	e.topic("v", 2, 3, nil)
	lead := e.leader("v", 0)
	other := int32(0)
	for _, id := range e.c.IDs {
		if id != lead.ID {
			other = id
		}
	}
	good := vals("a", "b")
	cases := []struct {
		name string
		req  cluster.ProduceReq
		to   int32
		want cluster.ErrCode
	}{
		{"garbage", cluster.ProduceReq{Topic: "v", Partition: 0, Batch: []byte("not a batch at all, really not"), Acks: cluster.AcksAll}, lead.ID, cluster.ErrInvalidRequest},
		{"truncated", cluster.ProduceReq{Topic: "v", Partition: 0, Batch: good[:len(good)-3], Acks: cluster.AcksAll}, lead.ID, cluster.ErrInvalidRequest},
		{"trailing bytes", cluster.ProduceReq{Topic: "v", Partition: 0, Batch: append(append([]byte(nil), good...), 1, 2, 3), Acks: cluster.AcksAll}, lead.ID, cluster.ErrInvalidRequest},
		{"empty batch", cluster.ProduceReq{Topic: "v", Partition: 0, Batch: emptyBatch(), Acks: cluster.AcksAll}, lead.ID, cluster.ErrInvalidRequest},
		{"too large", cluster.ProduceReq{Topic: "v", Partition: 0, Batch: vals(string(make([]byte, 3000))), Acks: cluster.AcksAll}, lead.ID, cluster.ErrMessageTooLarge},
		{"unknown topic", cluster.ProduceReq{Topic: "nope", Partition: 0, Batch: good, Acks: cluster.AcksAll}, lead.ID, cluster.ErrUnknownTopic},
		{"unknown partition", cluster.ProduceReq{Topic: "v", Partition: 9, Batch: good, Acks: cluster.AcksAll}, lead.ID, cluster.ErrUnknownPartition},
		{"negative partition", cluster.ProduceReq{Topic: "v", Partition: -1, Batch: good, Acks: cluster.AcksAll}, lead.ID, cluster.ErrUnknownPartition},
	}
	for _, tc := range cases {
		if r := e.produce(tc.to, tc.req); r.Err != tc.want || r.BaseOffset != -1 {
			t.Errorf("%s: got %v base %d, want %v", tc.name, r.Err, r.BaseOffset, tc.want)
		}
	}
	// A follower refuses with a leader hint.
	r := e.produce(other, cluster.ProduceReq{Topic: "v", Partition: 0, Batch: good, Acks: cluster.AcksAll})
	if r.Err != cluster.ErrNotLeader || r.Leader != lead.ID {
		t.Errorf("follower produce: %v leader hint %d, want not_leader hint %d", r.Err, r.Leader, lead.ID)
	}
	// None of the rejected requests wrote anything.
	if vs, _ := e.readAll("v", 0); len(vs) != 0 {
		t.Fatalf("rejected requests left %d records", len(vs))
	}
}

func emptyBatch() []byte {
	raw, _ := record.Encode(record.NewBatch(nil, record.None))
	return raw
}

func TestAcksLevels(t *testing.T) {
	e := newEnv(t, 12, 3, nil)
	e.topic("a", 1, 3, nil)
	lead := e.leader("a", 0)
	r := e.produce(lead.ID, cluster.ProduceReq{Topic: "a", Partition: 0, Batch: vals("none"), Acks: cluster.AcksNone})
	if r.Err != cluster.ErrNone || r.BaseOffset != -1 {
		t.Fatalf("acks none: %+v", r)
	}
	r = e.produce(lead.ID, cluster.ProduceReq{Topic: "a", Partition: 0, Batch: vals("leader"), Acks: cluster.AcksLeader})
	if r.Err != cluster.ErrNone || r.BaseOffset != -1 {
		t.Fatalf("acks leader: %+v", r)
	}
	r = e.produce(lead.ID, cluster.ProduceReq{Topic: "a", Partition: 0, Batch: vals("all1", "all2"), Acks: cluster.AcksAll})
	if r.Err != cluster.ErrNone || r.BaseOffset != 2 {
		t.Fatalf("acks all: %+v", r)
	}
	e.c.Run(500)
	vs, offs := e.readAll("a", 0)
	if fmt.Sprint(vs) != "[none leader all1 all2]" || fmt.Sprint(offs) != "[0 1 2 3]" {
		t.Fatalf("log: %v %v", vs, offs)
	}
}

func TestIdempotentProducerDedupeAndSequenceCheck(t *testing.T) {
	e := newEnv(t, 13, 3, nil)
	e.topic("i", 1, 3, nil)
	var pid int64
	ctl := e.c.ControllerID()
	if !e.c.Do(ctl, 5000, func(b *cluster.Broker, done func()) {
		b.AllocProducerID(func(r cluster.PIDResp) { pid = r.ProducerID; done() })
	}) || pid == 0 {
		t.Fatal("no producer id")
	}
	var pid2 int64
	e.c.Do(ctl, 5000, func(b *cluster.Broker, done func()) {
		b.AllocProducerID(func(r cluster.PIDResp) { pid2 = r.ProducerID; done() })
	})
	if pid2 == pid || pid2 == 0 {
		t.Fatalf("producer ids not unique: %d %d", pid, pid2)
	}
	r1 := e.produceAll("i", 0, idemBatch(pid, 0, "x0", "x1"))
	if r1.Err != cluster.ErrNone || r1.BaseOffset != 0 || r1.Duplicate {
		t.Fatalf("first: %+v", r1)
	}
	retry := e.produceAll("i", 0, idemBatch(pid, 0, "x0", "x1"))
	if retry.Err != cluster.ErrNone || !retry.Duplicate || retry.BaseOffset != 0 {
		t.Fatalf("retry must be recognised: %+v", retry)
	}
	next := e.produceAll("i", 0, idemBatch(pid, 2, "x2"))
	if next.Err != cluster.ErrNone || next.Duplicate || next.BaseOffset != 2 {
		t.Fatalf("next: %+v", next)
	}
	gap := e.produceAll("i", 0, idemBatch(pid, 9, "x9"))
	if gap.Err != cluster.ErrOutOfOrderSequence {
		t.Fatalf("sequence gap: %+v", gap)
	}
	// A different producer id has an independent sequence space.
	other := e.produceAll("i", 0, idemBatch(pid2, 0, "y0"))
	if other.Err != cluster.ErrNone || other.Duplicate {
		t.Fatalf("other producer: %+v", other)
	}
	e.c.Run(300)
	vs, _ := e.readAll("i", 0)
	if fmt.Sprint(vs) != "[x0 x1 x2 y0]" {
		t.Fatalf("log %v", vs)
	}
	st := e.leader("i", 0).B.Status()
	if st.Counters["duplicate_batches"] == 0 {
		t.Fatal("duplicate counter not incremented")
	}
}

func TestFetchLongPollAndRanges(t *testing.T) {
	e := newEnv(t, 14, 3, nil)
	e.topic("f", 1, 3, nil)
	lead := e.leader("f", 0)
	// Long poll at the end of an empty log returns after the wait with no data.
	start := e.c.Net.Now()
	r := e.fetch(lead.ID, cluster.FetchReq{Topic: "f", Partition: 0, Offset: 0, MaxWaitMs: 400, MaxBytes: 1 << 16})
	if r.Err != cluster.ErrNone || len(r.Batches) != 0 || e.c.Net.Now()-start < 380 {
		t.Fatalf("empty long poll: %+v after %dms", r, e.c.Net.Now()-start)
	}
	// A waiting fetch is woken by an append well before its deadline.
	var got cluster.FetchResp
	done := false
	e.c.RPC(lead.ID, func(b *cluster.Broker, reply func(func())) {
		b.Fetch(cluster.FetchReq{Topic: "f", Partition: 0, Offset: 0, MaxWaitMs: 10000, MaxBytes: 1 << 16}, func(x cluster.FetchResp) {
			reply(func() { got, done = x, true })
		})
	})
	e.c.Run(200)
	if done {
		t.Fatal("long poll returned before data arrived")
	}
	t0 := e.c.Net.Now()
	e.produceAll("f", 0, vals("wake"))
	e.c.RunUntil(2000, func() bool { return done })
	if !done || len(got.Batches) == 0 || e.c.Net.Now()-t0 > 1000 {
		t.Fatalf("waiter not woken promptly: %+v done=%v", got, done)
	}
	// Offsets beyond the end and below the start are rejected with the valid range.
	r = e.fetch(lead.ID, cluster.FetchReq{Topic: "f", Partition: 0, Offset: 99, MaxBytes: 1 << 16})
	if r.Err != cluster.ErrOffsetOutOfRange || r.StartOffset != 0 {
		t.Fatalf("out of range: %+v", r)
	}
	// MaxBytes smaller than a batch still returns one batch (progress guarantee).
	for i := 0; i < 5; i++ {
		e.produceAll("f", 0, vals(fmt.Sprintf("big%d", i), "pad"))
	}
	r = e.fetch(lead.ID, cluster.FetchReq{Topic: "f", Partition: 0, Offset: 1, MaxBytes: 1})
	if r.Err != cluster.ErrNone || len(r.Batches) == 0 || r.NextOffset <= 1 {
		t.Fatalf("tiny maxbytes: %+v", r)
	}
	// Unknown topic, partition and non-leader replicas.
	if r := e.fetch(lead.ID, cluster.FetchReq{Topic: "zz", Partition: 0}); r.Err != cluster.ErrUnknownTopic {
		t.Fatalf("unknown topic: %v", r.Err)
	}
	if r := e.fetch(lead.ID, cluster.FetchReq{Topic: "f", Partition: 4}); r.Err != cluster.ErrUnknownPartition {
		t.Fatalf("unknown partition: %v", r.Err)
	}
	for _, id := range e.c.IDs {
		if id != lead.ID {
			if r := e.fetch(id, cluster.FetchReq{Topic: "f", Partition: 0, Offset: 0, MaxBytes: 100}); r.Err != cluster.ErrNotLeader || r.Leader != lead.ID {
				t.Fatalf("follower fetch: %+v", r)
			}
		}
	}
}

func TestListOffsetsAndMetadata(t *testing.T) {
	e := newEnv(t, 15, 3, nil)
	e.topic("m", 2, 3, nil)
	lead := e.leader("m", 1)
	for i := 0; i < 4; i++ {
		recs := []record.Record{{Timestamp: int64(1000 * (i + 1)), Value: []byte(fmt.Sprint(i))}}
		raw, _ := record.Encode(record.NewBatch(recs, record.None))
		if r := e.produceAll("m", 1, raw); r.Err != cluster.ErrNone {
			t.Fatal(r.Err)
		}
	}
	e.c.Run(200)
	if r := lead.B.ListOffsets("m", 1, cluster.OffsetEarliest); r.Err != cluster.ErrNone || r.Offset != 0 {
		t.Fatalf("earliest: %+v", r)
	}
	if r := lead.B.ListOffsets("m", 1, cluster.OffsetLatest); r.Err != cluster.ErrNone || r.Offset != 4 {
		t.Fatalf("latest: %+v", r)
	}
	if r := lead.B.ListOffsets("m", 1, 2500); r.Err != cluster.ErrNone || r.Offset != 2 {
		t.Fatalf("by time 2500: %+v", r)
	}
	if r := lead.B.ListOffsets("m", 1, 99999); r.Err != cluster.ErrNone || r.Offset != 4 {
		t.Fatalf("by time past end: %+v", r)
	}
	if r := lead.B.ListOffsets("nope", 0, cluster.OffsetLatest); r.Err != cluster.ErrUnknownTopic {
		t.Fatal(r.Err)
	}
	if r := lead.B.ListOffsets("m", 7, cluster.OffsetLatest); r.Err != cluster.ErrUnknownPartition {
		t.Fatal(r.Err)
	}
	for _, id := range e.c.IDs {
		if id != lead.ID {
			if r := e.c.Nodes[id].B.ListOffsets("m", 1, cluster.OffsetLatest); r.Err != cluster.ErrNotLeader {
				t.Fatalf("follower list offsets: %+v", r)
			}
		}
	}
	md := lead.B.Metadata(nil)
	if len(md.Brokers) != 3 || len(md.Topics) != 1 || md.Topics[0].Name != "m" || len(md.Topics[0].Partitions) != 2 {
		t.Fatalf("metadata: %+v", md)
	}
	if md.Controller != e.c.ControllerID() {
		t.Fatalf("controller %d, want %d", md.Controller, e.c.ControllerID())
	}
	alive := 0
	for _, b := range md.Brokers {
		if b.Alive {
			alive++
		}
	}
	if alive != 3 {
		t.Fatalf("alive brokers %d", alive)
	}
	md = lead.B.Metadata([]string{"m", "ghost"})
	if len(md.Topics) != 2 || md.Topics[1].Err != cluster.ErrUnknownTopic {
		t.Fatalf("named metadata: %+v", md.Topics)
	}
	if pi := md.Topics[0].Partitions[1]; pi.Leader != lead.ID || len(pi.Replicas) != 3 {
		t.Fatalf("partition info %+v", pi)
	}
}

func TestCreateTopicErrors(t *testing.T) {
	e := newEnv(t, 16, 3, nil)
	create := func(to int32, name string, cfg cluster.TopicConfig) cluster.CreateTopicResp {
		var r cluster.CreateTopicResp
		if !e.c.Do(to, 5000, func(b *cluster.Broker, done func()) {
			b.CreateTopic(name, cfg, func(x cluster.CreateTopicResp) { r = x; done() })
		}) {
			t.Fatal("create did not complete")
		}
		return r
	}
	ctl := e.c.ControllerID()
	if r := create(ctl, "ok", cluster.TopicConfig{Partitions: 1, ReplicationFactor: 3}); r.Err != cluster.ErrNone {
		t.Fatal(r.Err)
	}
	if r := create(ctl, "ok", cluster.TopicConfig{Partitions: 1, ReplicationFactor: 3}); r.Err != cluster.ErrTopicExists {
		t.Fatalf("duplicate: %v", r.Err)
	}
	if r := create(ctl, "bad name!", cluster.TopicConfig{Partitions: 1}); r.Err != cluster.ErrInvalidRequest {
		t.Fatalf("invalid name: %v", r.Err)
	}
	if r := create(ctl, "toomany", cluster.TopicConfig{Partitions: 1, ReplicationFactor: 4}); r.Err != cluster.ErrInvalidReplication {
		t.Fatalf("rf>brokers: %v", r.Err)
	}
	if r := create(ctl, "defaults", cluster.TopicConfig{}); r.Err != cluster.ErrNone {
		t.Fatalf("defaults: %v", r.Err)
	}
	for _, id := range e.c.IDs {
		if id != ctl {
			r := create(id, "elsewhere", cluster.TopicConfig{Partitions: 1})
			if r.Err != cluster.ErrNotController || r.Controller != ctl {
				t.Fatalf("non-controller create: %+v", r)
			}
		}
	}
	// Placement spreads replicas: with RF 1 and 3 partitions each broker leads one.
	e.topic("spread", 3, 1, nil)
	seen := map[int32]bool{}
	for _, pm := range e.c.Controller().B.MetaState().Topics["spread"].Parts {
		seen[pm.Replicas[0]] = true
	}
	if len(seen) != 3 {
		t.Fatalf("placement not spread: %v", seen)
	}
}

func TestRateLimitThrottlesAndLoadSheds(t *testing.T) {
	e := newEnv(t, 17, 3, func(c *cluster.Config) {
		c.ProduceBytesPerSec = 2000
		c.ProduceBurstBytes = 600
		c.MaxPendingBytes = 4000
	})
	e.topic("r", 1, 3, nil)
	lead := e.leader("r", 0)
	batch := vals(string(make([]byte, 300)))
	var throttled, accepted int
	for i := 0; i < 6; i++ {
		lead.B.Produce(cluster.ProduceReq{Topic: "r", Partition: 0, Batch: batch, Acks: cluster.AcksAll, ClientID: "greedy"}, func(r cluster.ProduceResp) {
			if r.Err == cluster.ErrThrottled && r.ThrottleMs > 0 {
				throttled++
			}
			if r.Err == cluster.ErrNone {
				accepted++
			}
		})
	}
	e.c.Run(1000)
	if throttled == 0 || accepted == 0 {
		t.Fatalf("throttled=%d accepted=%d", throttled, accepted)
	}
	// Another client id has its own bucket.
	var other cluster.ProduceResp
	lead.B.Produce(cluster.ProduceReq{Topic: "r", Partition: 0, Batch: batch, Acks: cluster.AcksAll, ClientID: "polite"}, func(r cluster.ProduceResp) { other = r })
	e.c.Run(1000)
	if other.Err != cluster.ErrNone {
		t.Fatalf("independent client throttled: %+v", other)
	}
	if lead.B.Status().Counters["throttled_requests"] == 0 {
		t.Fatal("throttle counter")
	}
}

func TestMemoryAccountingShedsBestEffortFirst(t *testing.T) {
	e := newEnv(t, 18, 3, func(c *cluster.Config) { c.MaxPendingBytes = 3000; c.ShedSoftFraction = 0.5 })
	e.topic("s", 1, 3, nil)
	lead := e.leader("s", 0)
	batch := vals(string(make([]byte, 500)))
	var codes []cluster.ErrCode
	// Fill the pending window without advancing time so nothing is released.
	for i := 0; i < 8; i++ {
		lead.B.Produce(cluster.ProduceReq{Topic: "s", Partition: 0, Batch: batch, Acks: cluster.AcksAll, ClientID: "c"}, func(r cluster.ProduceResp) { codes = append(codes, r.Err) })
	}
	var bestEffort cluster.ErrCode = 99
	lead.B.Produce(cluster.ProduceReq{Topic: "s", Partition: 0, Batch: batch, Acks: cluster.AcksNone, ClientID: "c"}, func(r cluster.ProduceResp) { bestEffort = r.Err })
	if bestEffort != cluster.ErrOverloaded {
		t.Fatalf("best-effort request above the soft limit must be shed, got %v", bestEffort)
	}
	if lead.B.Status().PendingBytes == 0 {
		t.Fatal("pending bytes not accounted")
	}
	e.c.Run(3000)
	over := 0
	for _, c := range codes {
		if c == cluster.ErrOverloaded {
			over++
		}
	}
	if over == 0 {
		t.Fatalf("guaranteed requests beyond the hard limit must be refused: %v", codes)
	}
	st := lead.B.Status()
	if st.PendingBytes != 0 || st.PeakPending == 0 || st.Counters["shed_requests"] == 0 {
		t.Fatalf("accounting after drain: pending=%d peak=%d shed=%d", st.PendingBytes, st.PeakPending, st.Counters["shed_requests"])
	}
}

func TestProduceTimeoutWhenQuorumLost(t *testing.T) {
	e := newEnv(t, 19, 3, func(c *cluster.Config) { c.ProduceTimeoutMs = 1500 })
	e.topic("q", 1, 3, nil)
	lead := e.leader("q", 0)
	for _, id := range e.c.IDs {
		if id != lead.ID {
			e.c.Kill(id)
		}
	}
	var r cluster.ProduceResp
	done := false
	lead.B.Produce(cluster.ProduceReq{Topic: "q", Partition: 0, Batch: vals("lost"), Acks: cluster.AcksAll}, func(x cluster.ProduceResp) { r, done = x, true })
	e.c.RunUntil(10000, func() bool { return done })
	if !done || r.Err == cluster.ErrNone {
		t.Fatalf("a write that cannot reach a quorum must not be acknowledged: %+v done=%v", r, done)
	}
	// Whatever the refusal was (timeout, or leadership lost to check-quorum),
	// the leader's accounting must have been released.
	e.c.Run(5000)
	if p := lead.B.Status().PendingBytes; p != 0 {
		t.Fatalf("pending bytes leaked: %d", p)
	}
}

func TestGroupLifecycleAndFencing(t *testing.T) {
	e := newEnv(t, 20, 3, nil)
	e.topic("g", 4, 3, nil)
	ctl := e.c.ControllerID()
	join := func(group, member string, topics ...string) cluster.JoinGroupResp {
		var r cluster.JoinGroupResp
		if !e.c.Do(ctl, 5000, func(b *cluster.Broker, done func()) {
			b.JoinGroup(cluster.JoinGroupReq{Group: group, Member: member, Topics: topics, SessionMs: 3000}, func(x cluster.JoinGroupResp) { r = x; done() })
		}) {
			t.Fatal("join timed out")
		}
		return r
	}
	a := join("grp", "", "g")
	if a.Err != cluster.ErrNone || a.Member == "" || len(a.Assignment) != 4 || a.Generation < 1 {
		t.Fatalf("first join: %+v", a)
	}
	b := join("grp", "", "g")
	if b.Err != cluster.ErrNone || b.Member == a.Member || b.Generation <= a.Generation || len(b.Assignment) != 2 {
		t.Fatalf("second join: %+v", b)
	}
	if r := join("grp", "bad", "g"); r.Err != cluster.ErrNone {
		t.Fatal(r.Err)
	}
	if r := join("", "x", "g"); r.Err != cluster.ErrInvalidRequest {
		t.Fatalf("empty group: %v", r.Err)
	}
	if r := join("grp", "x"); r.Err != cluster.ErrInvalidRequest {
		t.Fatalf("no topics: %v", r.Err)
	}
	ctlNode := e.c.Nodes[ctl].B
	g := ctlNode.MetaState().Groups["grp"]
	gen := g.Generation
	// Member a was displaced: its generation is stale, its partitions have moved.
	hb := ctlNode.Heartbeat("grp", a.Member, a.Generation)
	if hb.Err != cluster.ErrIllegalGeneration || hb.Generation != gen {
		t.Fatalf("stale heartbeat: %+v", hb)
	}
	if hb := ctlNode.Heartbeat("grp", "ghost", gen); hb.Err != cluster.ErrUnknownMember {
		t.Fatalf("ghost heartbeat: %+v", hb)
	}
	commit := func(member string, generation int32, offs map[cluster.TP]int64) cluster.GroupResp {
		var r cluster.GroupResp
		e.c.Do(ctl, 5000, func(br *cluster.Broker, done func()) {
			br.CommitOffsets(cluster.CommitReq{Group: "grp", Member: member, Generation: generation, Offsets: offs}, func(x cluster.GroupResp) { r = x; done() })
		})
		return r
	}
	mem := g.Members[b.Member]
	if len(mem.Assign) == 0 {
		t.Fatal("member b has nothing assigned")
	}
	mine := mem.Assign[0]
	var notMine cluster.TP
	for tp := range ownedByOthers(g, b.Member) {
		notMine = tp
		break
	}
	if r := commit(b.Member, gen, map[cluster.TP]int64{mine: 5}); r.Err != cluster.ErrNone {
		t.Fatalf("valid commit: %+v", r)
	}
	if r := commit(b.Member, gen-1, map[cluster.TP]int64{mine: 6}); r.Err != cluster.ErrIllegalGeneration {
		t.Fatalf("stale generation commit: %+v", r)
	}
	if r := commit(a.Member, gen, map[cluster.TP]int64{mine: 7}); r.Err != cluster.ErrUnknownMember && r.Err != cluster.ErrNotAssigned {
		t.Fatalf("commit by a member that no longer holds the partition: %+v", r)
	}
	if r := commit(b.Member, gen, map[cluster.TP]int64{notMine: 7}); r.Err != cluster.ErrNotAssigned {
		t.Fatalf("commit for a partition owned by another member: %+v", r)
	}
	if r := commit(b.Member, gen, map[cluster.TP]int64{{Topic: "ghost", Partition: 0}: 1}); r.Err == cluster.ErrNone {
		t.Fatal("commit for an unknown topic accepted")
	}
	if r := commit("", -1, map[cluster.TP]int64{mine: 3}); r.Err != cluster.ErrNone {
		t.Fatalf("standalone commit: %+v", r)
	}
	fo := ctlNode.FetchOffsets("grp", []cluster.TP{mine, notMine})
	if fo.Err != cluster.ErrNone || fo.Offsets[mine] != 3 || fo.Offsets[notMine] != -1 {
		t.Fatalf("fetch offsets: %+v", fo)
	}
	if fo := ctlNode.FetchOffsets("nogroup", []cluster.TP{mine}); fo.Offsets[mine] != -1 {
		t.Fatalf("unknown group offsets: %+v", fo)
	}
	// Leaving triggers a rebalance that gives everything to the remaining member.
	var lg cluster.GroupResp
	e.c.Do(ctl, 5000, func(br *cluster.Broker, done func()) {
		br.LeaveGroup("grp", b.Member, func(x cluster.GroupResp) { lg = x; done() })
	})
	if lg.Err != cluster.ErrNone || lg.Generation <= gen {
		t.Fatalf("leave: %+v", lg)
	}
	e.c.Do(ctl, 5000, func(br *cluster.Broker, done func()) {
		br.LeaveGroup("grp", b.Member, func(x cluster.GroupResp) { lg = x; done() })
	})
	if lg.Err != cluster.ErrUnknownMember {
		t.Fatalf("second leave: %+v", lg)
	}
	// Non-controllers redirect.
	for _, id := range e.c.IDs {
		if id != ctl {
			if r := e.c.Nodes[id].B.Heartbeat("grp", a.Member, 1); r.Err != cluster.ErrNotController || r.Controller != ctl {
				t.Fatalf("heartbeat at non-controller: %+v", r)
			}
			if fo := e.c.Nodes[id].B.FetchOffsets("grp", nil); fo.Err != cluster.ErrNotController {
				t.Fatalf("fetch offsets at non-controller: %+v", fo)
			}
		}
	}
}

func ownedByOthers(g *cluster.Group, member string) map[cluster.TP]bool {
	out := map[cluster.TP]bool{}
	for id, m := range g.Members {
		if id != member {
			for _, tp := range m.Assign {
				out[tp] = true
			}
		}
	}
	return out
}

func TestGroupSessionExpiryRemovesSilentMember(t *testing.T) {
	e := newEnv(t, 21, 3, nil)
	e.topic("x", 2, 3, nil)
	ctl := e.c.ControllerID()
	var m1, m2 cluster.JoinGroupResp
	e.c.Do(ctl, 5000, func(b *cluster.Broker, done func()) {
		b.JoinGroup(cluster.JoinGroupReq{Group: "s", Topics: []string{"x"}, SessionMs: 2000}, func(r cluster.JoinGroupResp) { m1 = r; done() })
	})
	e.c.Do(ctl, 5000, func(b *cluster.Broker, done func()) {
		b.JoinGroup(cluster.JoinGroupReq{Group: "s", Topics: []string{"x"}, SessionMs: 2000}, func(r cluster.JoinGroupResp) { m2 = r; done() })
	})
	// m1 keeps heartbeating, m2 falls silent.
	e.c.RunUntil(20000, func() bool {
		e.c.Nodes[ctl].B.Heartbeat("s", m1.Member, 0)
		g := e.c.Nodes[ctl].B.MetaState().Groups["s"]
		return g != nil && g.Members[m2.Member] == nil
	})
	g := e.c.Nodes[ctl].B.MetaState().Groups["s"]
	if g.Members[m2.Member] != nil || g.Members[m1.Member] == nil {
		t.Fatalf("expiry: members %v", g.Members)
	}
	if len(g.Members[m1.Member].Assign) != 2 {
		t.Fatalf("survivor should own both partitions, has %v", g.Members[m1.Member].Assign)
	}
}

func TestGroupFollowsNewTopicPartitions(t *testing.T) {
	e := newEnv(t, 22, 3, nil)
	e.topic("t1", 2, 3, nil)
	ctl := e.c.ControllerID()
	var j cluster.JoinGroupResp
	e.c.Do(ctl, 5000, func(b *cluster.Broker, done func()) {
		b.JoinGroup(cluster.JoinGroupReq{Group: "n", Topics: []string{"t1", "t2"}, SessionMs: 60000}, func(r cluster.JoinGroupResp) { j = r; done() })
	})
	gen := j.Generation
	e.topic("t2", 3, 3, nil)
	g := e.c.Nodes[ctl].B.MetaState().Groups["n"]
	if g.Generation <= gen || len(g.Members[j.Member].Assign) != 5 {
		t.Fatalf("subscription to a later-created topic: gen %d->%d assign %v", gen, g.Generation, g.Members[j.Member].Assign)
	}
}

func TestRestartRecoversEverything(t *testing.T) {
	e := newEnv(t, 23, 3, nil)
	e.topic("d", 2, 3, nil)
	for i := 0; i < 40; i++ {
		if r := e.produceAll("d", int32(i%2), vals(fmt.Sprintf("v%d", i))); r.Err != cluster.ErrNone {
			t.Fatal(r.Err)
		}
	}
	ctl := e.c.ControllerID()
	e.c.Do(ctl, 5000, func(b *cluster.Broker, done func()) {
		b.JoinGroup(cluster.JoinGroupReq{Group: "keep", Topics: []string{"d"}, SessionMs: 600000}, func(cluster.JoinGroupResp) { done() })
	})
	e.c.Do(ctl, 5000, func(b *cluster.Broker, done func()) {
		b.CommitOffsets(cluster.CommitReq{Group: "keep", Generation: -1, Offsets: map[cluster.TP]int64{{Topic: "d", Partition: 1}: 11}}, func(cluster.GroupResp) { done() })
	})
	e.c.Run(500)
	// Power loss on every broker at once.
	for _, id := range e.c.IDs {
		e.c.Kill(id)
	}
	e.c.Run(500)
	for _, id := range e.c.IDs {
		e.c.Restart(id)
	}
	if !e.c.RunUntil(30000, func() bool { return e.c.Controller() != nil && e.c.WaitLeaders("d", 100) }) {
		t.Fatal("cluster did not recover")
	}
	for part := int32(0); part < 2; part++ {
		vs, offs := e.readAll("d", part)
		if len(vs) != 20 {
			t.Fatalf("partition %d recovered %d records, want 20", part, len(vs))
		}
		for i, o := range offs {
			if o != int64(i) {
				t.Fatalf("offsets not contiguous after restart: %v", offs)
			}
		}
	}
	fo := e.c.Controller().B.FetchOffsets("keep", []cluster.TP{{Topic: "d", Partition: 1}})
	if fo.Offsets[cluster.TP{Topic: "d", Partition: 1}] != 11 {
		t.Fatalf("committed offset lost across restart: %+v", fo)
	}
	// New writes continue at the right offset.
	if r := e.produceAll("d", 0, vals("after")); r.Err != cluster.ErrNone || r.BaseOffset != 20 {
		t.Fatalf("write after restart: %+v", r)
	}
}

func TestLaggingReplicaCatchesUpBySnapshotTransfer(t *testing.T) {
	e := newEnv(t, 24, 3, nil)
	e.topic("c", 1, 3, nil)
	lead := e.leader("c", 0)
	var victim int32
	for _, id := range e.c.IDs {
		if id != lead.ID {
			victim = id
		}
	}
	e.produceAll("c", 0, vals("seed"))
	e.c.Kill(victim)
	for i := 0; i < 150; i++ {
		if r := e.produceAll("c", 0, vals(fmt.Sprintf("n%d", i))); r.Err != cluster.ErrNone {
			t.Fatal(r.Err)
		}
	}
	e.c.Run(1000)
	lp := e.c.Nodes[lead.ID].B.Partition(cluster.TP{Topic: "c", Partition: 0})
	if lp == nil || lp.Node() == nil {
		t.Fatal("leader replica missing")
	}
	// The leader has discarded the log prefix the victim still needs, so the
	// only way to catch up is a snapshot.
	if first := lp.Node().Storage().FirstIndex(); first <= 5 {
		t.Fatalf("leader still holds early entries (first index %d); test would not use a snapshot", first)
	}
	if e.c.Nodes[lead.ID].B.Status().Counters["wal_compactions"] == 0 {
		t.Fatal("no WAL compaction happened")
	}
	e.c.Restart(victim)
	want := lp.Log().EndOffset()
	ok := e.c.RunUntil(30000, func() bool {
		p := e.c.Nodes[victim].B.Partition(cluster.TP{Topic: "c", Partition: 0})
		return p != nil && p.Log() != nil && p.Log().EndOffset() == want && !p.Degraded()
	})
	if !ok {
		t.Fatal("restarted replica did not catch up")
	}
	vp := e.c.Nodes[victim].B.Partition(cluster.TP{Topic: "c", Partition: 0})
	if vp.Node().Storage().Snapshot().Index == 0 {
		t.Fatal("replica caught up without installing a snapshot")
	}
	// Byte-identical logs.
	a, _, _ := lp.Log().Read(0, 1<<22)
	b, _, _ := vp.Log().Read(0, 1<<22)
	if string(a) != string(b) {
		t.Fatal("replica log differs from leader after snapshot transfer")
	}
}

func TestReassignMovesPartitionAndRefusesOverlap(t *testing.T) {
	e := newEnv(t, 25, 4, nil)
	e.topic("p", 1, 3, nil)
	for i := 0; i < 25; i++ {
		e.produceAll("p", 0, vals(fmt.Sprintf("w%d", i)))
	}
	ctl := e.c.ControllerID()
	cur := e.c.Controller().B.MetaState().Topics["p"].Parts[0].Replicas
	var absent int32
	for _, id := range e.c.IDs {
		found := false
		for _, r := range cur {
			if r == id {
				found = true
			}
		}
		if !found {
			absent = id
		}
	}
	target := []int32{cur[1], cur[2], absent}
	reassign := func(target []int32) cluster.AdminResp {
		var r cluster.AdminResp
		e.c.Do(ctl, 5000, func(b *cluster.Broker, done func()) {
			b.Reassign("p", 0, target, func(x cluster.AdminResp) { r = x; done() })
		})
		return r
	}
	if r := reassign(target); r.Err != cluster.ErrNone {
		t.Fatalf("reassign: %v", r.Err)
	}
	// A different target while the first is still in flight is refused (it would
	// orphan members that are part-way through the change).
	if r := reassign([]int32{cur[0], cur[1], absent}); r.Err != cluster.ErrInProgress {
		t.Fatalf("overlapping reassignment: %v", r.Err)
	}
	// Repeating the same target is harmless.
	if r := reassign(target); r.Err != cluster.ErrNone {
		t.Fatalf("idempotent reassign: %v", r.Err)
	}
	done := e.c.RunUntil(60000, func() bool {
		pm := e.c.Controller().B.MetaState().Topics["p"].Parts[0]
		return pm.Target == nil && fmt.Sprint(sorted(pm.Replicas)) == fmt.Sprint(sorted(target))
	})
	if !done {
		t.Fatalf("reassignment did not finish: %+v", e.c.Controller().B.MetaState().Topics["p"].Parts[0])
	}
	e.c.Run(2000)
	if e.c.Nodes[cur[0]].B.Partition(cluster.TP{Topic: "p", Partition: 0}) != nil {
		t.Fatal("removed replica still hosted")
	}
	if len(e.c.Nodes[cur[0]].FS.Paths(fmt.Sprintf("data/b%d/partitions/p/0/log", cur[0]))) != 0 {
		t.Fatal("removed replica's files not deleted")
	}
	np := e.c.Nodes[absent].B.Partition(cluster.TP{Topic: "p", Partition: 0})
	if np == nil || np.Log().EndOffset() != 25 {
		t.Fatalf("new replica did not receive the data: %v", np)
	}
	vs, _ := e.readAll("p", 0)
	if len(vs) != 25 {
		t.Fatalf("data after reassign: %d records", len(vs))
	}
	// Validation.
	if r := reassign([]int32{1, 1}); r.Err != cluster.ErrInvalidReplication {
		t.Fatalf("duplicate replicas: %v", r.Err)
	}
	if r := reassign([]int32{9}); r.Err != cluster.ErrInvalidReplication {
		t.Fatalf("unknown broker: %v", r.Err)
	}
	if r := reassign(nil); r.Err != cluster.ErrInvalidReplication {
		t.Fatalf("empty target: %v", r.Err)
	}
	var r cluster.AdminResp
	e.c.Do(ctl, 5000, func(b *cluster.Broker, done func()) {
		b.Reassign("p", 5, target, func(x cluster.AdminResp) { r = x; done() })
	})
	if r.Err != cluster.ErrUnknownPartition {
		t.Fatalf("unknown partition: %v", r.Err)
	}
}

func sorted(s []int32) []int32 {
	out := append([]int32(nil), s...)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func TestDiskFullFailsStopThenRecovers(t *testing.T) {
	e := newEnv(t, 26, 3, func(c *cluster.Config) { c.RecoveryBackoffMs = 300 })
	e.topic("df", 1, 3, nil)
	for i := 0; i < 5; i++ {
		e.produceAll("df", 0, vals(fmt.Sprintf("pre%d", i)))
	}
	lead := e.leader("df", 0)
	lead.FS.SetLimit(lead.FS.Used() + 200)
	failures, successes := 0, 0
	for i := 0; i < 20; i++ {
		var r cluster.ProduceResp
		done := false
		e.c.RPC(lead.ID, func(b *cluster.Broker, reply func(func())) {
			b.Produce(cluster.ProduceReq{Topic: "df", Partition: 0, Batch: vals(fmt.Sprintf("full%d", i), "pad", "pad", "pad"), Acks: cluster.AcksAll}, func(x cluster.ProduceResp) {
				reply(func() { r, done = x, true })
			})
		})
		e.c.RunUntil(5000, func() bool { return done })
		if !done {
			t.Fatal("a produce against a full disk neither succeeded nor failed")
		}
		if r.Err == cluster.ErrNone {
			successes++
		} else {
			failures++
		}
	}
	if failures == 0 {
		t.Fatal("disk exhaustion never surfaced as an error")
	}
	lead.FS.SetLimit(-1)
	// The cluster serves again, from the old leader or a new one, and nothing
	// that was acknowledged has been lost or reordered.
	if r := e.produceAll("df", 0, vals("post")); r.Err != cluster.ErrNone {
		t.Fatalf("no recovery after space returned: %v", r.Err)
	}
	e.c.Run(2000)
	vs, offs := e.readAll("df", 0)
	for i, o := range offs {
		if o != int64(i) {
			t.Fatalf("offsets %v", offs)
		}
	}
	if len(vs) < 6 || vs[0] != "pre0" || vs[len(vs)-1] != "post" {
		t.Fatalf("log after disk full: %v", vs)
	}
	_ = successes
}

func TestCorruptSegmentIsDetectedNeverServed(t *testing.T) {
	e := newEnv(t, 27, 3, nil)
	e.topic("cr", 1, 3, nil)
	for i := 0; i < 80; i++ {
		e.produceAll("cr", 0, vals(fmt.Sprintf("record-%03d-with-some-padding", i)))
	}
	e.c.Run(500)
	lead := e.leader("cr", 0)
	var segs []string
	for _, p := range lead.FS.Paths(fmt.Sprintf("data/b%d/partitions/cr/0/log", lead.ID)) {
		if len(p) > 4 && p[len(p)-4:] == ".log" {
			segs = append(segs, p)
		}
	}
	if len(segs) < 2 {
		t.Fatalf("need closed segments, have %v", segs)
	}
	if err := lead.FS.Corrupt(segs[0], 100); err != nil {
		t.Fatal(err)
	}
	r := e.fetch(lead.ID, cluster.FetchReq{Topic: "cr", Partition: 0, Offset: 0, MaxBytes: 1 << 20})
	if r.Err != cluster.ErrCorrupt {
		t.Fatalf("a corrupt segment must produce %v, got %v with %d bytes", cluster.ErrCorrupt, r.Err, len(r.Batches))
	}
	if lead.B.Status().Counters["corrupt_reads"] == 0 {
		t.Fatal("corrupt read not counted")
	}
	// The damaged replica stops serving; another replica serves the full log.
	e.c.RunUntil(30000, func() bool {
		nl := e.c.PartitionLeader("cr", 0)
		return nl != nil && nl.ID != lead.ID
	})
	vs, _ := e.readAll("cr", 0)
	if len(vs) != 80 {
		t.Fatalf("surviving replicas serve %d of 80 records", len(vs))
	}
}

func TestRetentionAndCompactionRunInCluster(t *testing.T) {
	e := newEnv(t, 28, 3, func(c *cluster.Config) { c.MaintMs = 500; c.ScrubMs = 1000 })
	e.topic("ret", 1, 3, func(c *cluster.TopicConfig) { c.SegmentBytes = 400; c.RetentionBytes = 1500 })
	e.topic("cmp", 1, 3, func(c *cluster.TopicConfig) { c.SegmentBytes = 400; c.Compact = true; c.DeleteRetentionMs = 1 })
	keys := []string{"a", "b", "c"}
	for i := 0; i < 90; i++ {
		raw, _ := record.Encode(record.NewBatch([]record.Record{{Key: []byte(keys[i%3]), Value: []byte(fmt.Sprintf("val-%03d-padding-padding", i))}}, record.None))
		e.produceAll("ret", 0, raw)
		e.produceAll("cmp", 0, raw)
	}
	e.c.Run(8000)
	lead := e.leader("ret", 0)
	r := lead.B.ListOffsets("ret", 0, cluster.OffsetEarliest)
	if r.Err != cluster.ErrNone || r.Offset == 0 {
		t.Fatalf("size retention did not advance the start offset: %+v", r)
	}
	fr := e.fetch(lead.ID, cluster.FetchReq{Topic: "ret", Partition: 0, Offset: 0, MaxBytes: 1 << 16})
	if fr.Err != cluster.ErrOffsetOutOfRange || fr.StartOffset != r.Offset {
		t.Fatalf("fetch below retention start: %+v", fr)
	}
	// Compaction keeps the newest value of every key and drops older ones.
	vs, _ := e.readAll("cmp", 0)
	if len(vs) >= 90 {
		t.Fatalf("compaction removed nothing: %d records", len(vs))
	}
	latest := map[string]bool{"val-087-padding-padding": false, "val-088-padding-padding": false, "val-089-padding-padding": false}
	for _, v := range vs {
		if _, ok := latest[v]; ok {
			latest[v] = true
		}
	}
	for v, ok := range latest {
		if !ok {
			t.Fatalf("latest value %s of a key was compacted away; log has %d records", v, len(vs))
		}
	}
}

func TestPrepareShutdownHandsOverLeadership(t *testing.T) {
	e := newEnv(t, 29, 3, nil)
	e.topic("h", 2, 3, nil)
	lead := e.leader("h", 0)
	t0 := e.c.Net.Now()
	lead.B.PrepareShutdown()
	e.c.RunUntil(5000, func() bool {
		nl := e.c.PartitionLeader("h", 0)
		return nl != nil && nl.ID != lead.ID
	})
	nl := e.c.PartitionLeader("h", 0)
	if nl == nil || nl.ID == lead.ID {
		t.Fatal("leadership was not handed over")
	}
	// A planned handover is much faster than waiting out an election timeout.
	if took := e.c.Net.Now() - t0; took > 1500 {
		t.Fatalf("handover took %d ms", took)
	}
	if r := e.produceAll("h", 0, vals("x")); r.Err != cluster.ErrNone {
		t.Fatal(r.Err)
	}
}

func TestClosedBrokerRefusesAndGarbagePeersAreIgnored(t *testing.T) {
	e := newEnv(t, 30, 3, nil)
	e.topic("z", 1, 3, nil)
	b := e.c.Nodes[3].B
	for _, junk := range [][]byte{nil, {1}, {1, 0, 0, 0, 200, 1}, {3, 0, 0}, {99}, {1, 0, 0, 0, 1, 'x', 0, 0, 0, 2, 7, 7}} {
		b.HandlePeer(2, junk)
	}
	if b.Status().Counters["peer_bad_messages"] == 0 {
		t.Fatal("garbage peer messages not counted")
	}
	// A valid raft message that claims another sender is dropped.
	b.Close()
	var pr cluster.ProduceResp
	b.Produce(cluster.ProduceReq{Topic: "z", Partition: 0, Batch: vals("a"), Acks: cluster.AcksAll}, func(r cluster.ProduceResp) { pr = r })
	if pr.Err != cluster.ErrShuttingDown {
		t.Fatalf("closed broker produce: %v", pr.Err)
	}
	var fr cluster.FetchResp
	b.Fetch(cluster.FetchReq{Topic: "z"}, func(r cluster.FetchResp) { fr = r })
	if fr.Err != cluster.ErrShuttingDown {
		t.Fatalf("closed broker fetch: %v", fr.Err)
	}
	b.Close() // idempotent
	b.Tick()
	b.HandlePeer(1, []byte{2})
}

func TestBrokerConfigValidation(t *testing.T) {
	e := newEnv(t, 31, 3, nil)
	cfg := cluster.Config{ID: 9, Peers: map[int32]string{1: "a", 2: "b"}, FS: e.c.Nodes[1].FS, Dir: "x", Now: e.c.Net.Now,
		Send: func(int32, []byte) {}}
	if _, err := cluster.NewBroker(cfg); err == nil {
		t.Fatal("a broker that is not in its own peer list must be refused")
	}
}

func TestErrCodes(t *testing.T) {
	for c := cluster.ErrNone; c <= cluster.ErrInProgress; c++ {
		if c.String() == "" || c.Error() != c.String() {
			t.Fatalf("code %d has no name", c)
		}
	}
	if cluster.ErrCode(999).String() != "err(999)" {
		t.Fatal(cluster.ErrCode(999).String())
	}
	retriable := map[cluster.ErrCode]bool{cluster.ErrNotLeader: true, cluster.ErrNotController: true, cluster.ErrOverloaded: true,
		cluster.ErrTimeout: true, cluster.ErrThrottled: true, cluster.ErrProposalLost: true, cluster.ErrUnavailable: true,
		cluster.ErrShuttingDown: true, cluster.ErrStorage: true}
	for c := cluster.ErrNone; c <= cluster.ErrInProgress; c++ {
		if c.Retriable() != retriable[c] {
			t.Errorf("%v retriable=%v", c, c.Retriable())
		}
	}
	if !cluster.ValidTopicName("a.b_c-1") || cluster.ValidTopicName("") || cluster.ValidTopicName("a b") || cluster.ValidTopicName("a/b") {
		t.Fatal("topic name validation")
	}
	if (cluster.TP{Topic: "t", Partition: 3}).String() != "t/3" {
		t.Fatal("TP string")
	}
}

// Regression: on a single replica the entry commits and applies at once, before
// the leader-ack pass runs; the AcksLeader callback must still be answered
// (found by driving sfctl produce -acks leader against a one broker cluster,
// where the producer waited forever).
func TestAcksLeaderSingleReplicaIsAnswered(t *testing.T) {
	e := newEnv(t, 13, 1, nil)
	e.topic("one", 1, 1, nil)
	lead := e.leader("one", 0)
	for i := 0; i < 5; i++ {
		r := e.produce(lead.ID, cluster.ProduceReq{Topic: "one", Partition: 0, Batch: vals("x"), Acks: cluster.AcksLeader})
		if r.Err != cluster.ErrNone || r.BaseOffset != -1 {
			t.Fatalf("acks leader on one replica: %+v", r)
		}
	}
}

// Regression: a broker that has just started has not learned the metadata yet.
// A client holding a cached leader address can reach it directly, and then every
// request path must answer the retriable unavailable, never the final
// unknown_topic (found when the client began caching topic metadata and a restart
// test failed with unknown_topic from list offsets).
func TestFreshBrokerAnswersUnavailableNotUnknownTopic(t *testing.T) {
	b, err := cluster.NewBroker(cluster.Config{ID: 1, Peers: map[int32]string{1: "a", 2: "b", 3: "c"}, Dir: "/b1", FS: vfs.NewMem(1),
		Now: func() int64 { return 0 }, Send: func(int32, []byte) {}})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if r := b.ListOffsets("t", 0, cluster.OffsetLatest); r.Err != cluster.ErrUnavailable {
		t.Fatalf("list offsets: %v", r.Err)
	}
	var fr cluster.FetchResp
	b.Fetch(cluster.FetchReq{Topic: "t", Partition: 0, Offset: 0, MaxBytes: 1000}, func(r cluster.FetchResp) { fr = r })
	if fr.Err != cluster.ErrUnavailable {
		t.Fatalf("fetch: %v", fr.Err)
	}
	var pr cluster.ProduceResp
	b.Produce(cluster.ProduceReq{Topic: "t", Partition: 0, Batch: vals("x"), Acks: cluster.AcksAll}, func(r cluster.ProduceResp) { pr = r })
	if pr.Err != cluster.ErrUnavailable {
		t.Fatalf("produce: %v", pr.Err)
	}
	if md := b.Metadata([]string{"t"}); md.Topics[0].Err != cluster.ErrUnavailable {
		t.Fatalf("metadata: %v", md.Topics[0].Err)
	}
}
