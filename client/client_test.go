package client_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"streamforge/client"
	"streamforge/internal/cluster"
	"streamforge/internal/node"
	"streamforge/internal/wire"
)

// ---- harness ----

func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// proxy relays frames between a client and a broker and can misbehave on the
// broker to client direction: drop the next response and cut the connection,
// hold responses back, or swallow them all.
type proxy struct {
	ln        net.Listener
	target    string
	dropNext  atomic.Bool
	stall     atomic.Bool
	blackhole atomic.Bool
	wg        sync.WaitGroup
}

func newProxy(t *testing.T, target string) *proxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{ln: ln, target: target}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return p
}

func (p *proxy) addr() string { return p.ln.Addr().String() }

func (p *proxy) serve(c net.Conn) {
	s, err := net.Dial("tcp", p.target)
	if err != nil {
		c.Close()
		return
	}
	go func() { io.Copy(s, c); s.Close() }()
	br := bufio.NewReader(s)
	for {
		f, err := wire.ReadFrame(br, 0)
		if err != nil {
			c.Close()
			return
		}
		if p.blackhole.Load() {
			continue
		}
		if p.dropNext.CompareAndSwap(true, false) {
			c.Close()
			s.Close()
			return
		}
		for p.stall.Load() {
			time.Sleep(5 * time.Millisecond)
		}
		if wire.WriteFrame(c, f) != nil {
			s.Close()
			return
		}
	}
}

type env struct {
	t     *testing.T
	node  *node.Node
	proxy *proxy
	c     *client.Client
}

// newEnv starts one broker that advertises a proxy address, so that a client
// that follows metadata keeps talking through the proxy.
func newEnv(t *testing.T) *env {
	t.Helper()
	listen := freeAddr(t)
	px := newProxy(t, listen)
	n, err := node.Start(node.Config{ID: 1, Listen: listen, Advertise: px.addr(), DataDir: t.TempDir(), AllowAnonymous: true, TickInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, c := context.WithTimeout(context.Background(), 5*time.Second)
		n.Stop(ctx)
		c()
	})
	cl, err := client.New(client.Config{Brokers: []string{px.addr()}, RequestTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return &env{t: t, node: n, proxy: px, c: cl}
}

func (e *env) topic(name string, parts int32) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		err := e.c.CreateTopic(ctx, name, client.TopicConfig{Partitions: parts, ReplicationFactor: 1})
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			e.t.Fatalf("create topic: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func ctxT(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// readAll returns every record of a partition from offset 0.
func readAll(t *testing.T, c *client.Client, topic string, part int32) []client.Record {
	t.Helper()
	ctx := ctxT(t, 20*time.Second)
	end, err := c.ListOffset(ctx, topic, part, client.Latest)
	if err != nil {
		t.Fatal(err)
	}
	k, err := c.NewConsumer(ctx, client.ConsumerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close(ctx)
	if err := k.Assign(ctx, client.TP{Topic: topic, Partition: part}); err != nil {
		t.Fatal(err)
	}
	var out []client.Record
	for int64(len(out)) < end {
		recs, err := k.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, recs...)
	}
	return out
}

// ---- admin ----

func TestAdminOperations(t *testing.T) {
	e := newEnv(t)
	ctx := ctxT(t, 30*time.Second)
	e.topic("a", 3)
	err := e.c.CreateTopic(ctx, "a", client.TopicConfig{Partitions: 1, ReplicationFactor: 1})
	var ce *client.Error
	if !errors.As(err, &ce) || ce.Code != cluster.ErrTopicExists || !errors.Is(err, cluster.ErrTopicExists) || ce.Retriable() {
		t.Fatalf("duplicate topic: %v", err)
	}
	if err := e.c.CreateTopic(ctx, "bad name!", client.TopicConfig{Partitions: 1, ReplicationFactor: 1}); err == nil {
		t.Fatal("invalid topic name accepted")
	}
	if err := e.c.CreateTopic(ctx, "toomany", client.TopicConfig{Partitions: 1, ReplicationFactor: 5}); err == nil {
		t.Fatal("replication factor above the broker count accepted")
	}
	md, err := e.c.Metadata(ctx)
	if err != nil || len(md.Brokers) != 1 || md.Brokers[0].ID != 1 || !md.Brokers[0].Alive {
		t.Fatalf("metadata %+v %v", md, err)
	}
	n, err := e.c.PartitionCount(ctx, "a")
	if err != nil || n != 3 {
		t.Fatalf("partition count %d %v", n, err)
	}
	if _, err := e.c.PartitionCount(ctx, "missing"); err == nil {
		t.Fatal("unknown topic has a partition count")
	}
	if err := e.c.Ping(ctx, e.proxy.addr()); err != nil {
		t.Fatal(err)
	}
	st, err := e.c.Status(ctx, e.proxy.addr())
	if err != nil || st.ID != 1 || st.Topics != 1 {
		t.Fatalf("status %+v %v", st, err)
	}
	if err := e.c.Reassign(ctx, "a", 0, []int32{7}); err == nil {
		t.Fatal("reassignment to a broker that does not exist accepted")
	}
	if _, err := e.c.ListOffset(ctx, "missing", 0, client.Latest); err == nil {
		t.Fatal("offsets of an unknown topic")
	}
}

func TestClientLifecycleAndErrors(t *testing.T) {
	if _, err := client.New(client.Config{}); err == nil {
		t.Fatal("client without brokers accepted")
	}
	dead := freeAddr(t)
	c, err := client.New(client.Config{Brokers: []string{dead}, DialTimeout: 200 * time.Millisecond, RequestTimeout: 500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Metadata(ctxT(t, 3*time.Second)); err == nil {
		t.Fatal("metadata from an unreachable broker")
	}
	c.Close()
	c.Close() // idempotent
	if _, err := c.Metadata(context.Background()); !errors.Is(err, client.ErrClosed) {
		t.Fatalf("after close: %v", err)
	}
	e := newEnv(t)
	if !errors.Is(&client.Error{Code: cluster.ErrNotLeader}, cluster.ErrNotLeader) || !(&client.Error{Code: cluster.ErrNotLeader}).Retriable() {
		t.Fatal("not_leader must be retriable")
	}
	_ = e
}

// ---- producer ----

func TestProducerOrderOffsetsAndPartitioning(t *testing.T) {
	e := newEnv(t)
	e.topic("t", 3)
	ctx := ctxT(t, 30*time.Second)
	p := e.c.NewProducer(client.ProducerConfig{})
	perPart := map[int32][]string{}
	for i := 0; i < 60; i++ {
		key := fmt.Sprintf("key-%d", i%6)
		r, err := p.SendSync(ctx, client.Message{Topic: "t", Key: []byte(key), Value: []byte(fmt.Sprintf("%s:%d", key, i))})
		if err != nil {
			t.Fatal(err)
		}
		if want := int32(client.HashPartitioner([]byte(key), 3)); r.Partition != want {
			t.Fatalf("key %s went to partition %d, hash says %d", key, r.Partition, want)
		}
		if r.Offset != int64(len(perPart[r.Partition])) {
			t.Fatalf("offset %d, want %d", r.Offset, len(perPart[r.Partition]))
		}
		perPart[r.Partition] = append(perPart[r.Partition], fmt.Sprintf("%s:%d", key, i))
	}
	for part, want := range perPart {
		got := readAll(t, e.c, "t", part)
		if len(got) != len(want) {
			t.Fatalf("partition %d holds %d records, want %d", part, len(got), len(want))
		}
		for i := range got {
			if string(got[i].Value) != want[i] {
				t.Fatalf("partition %d offset %d: %q want %q", part, i, got[i].Value, want[i])
			}
		}
	}
	if client.HashPartitioner(nil, 3) != -1 {
		t.Fatal("nil key must ask for sticky spreading")
	}
	// Keyless messages are spread, not pinned to one partition forever.
	p2 := e.c.NewProducer(client.ProducerConfig{BatchRecords: 5})
	seen := map[int32]bool{}
	for i := 0; i < 40; i++ {
		r, err := p2.SendSync(ctx, client.Message{Topic: "t", Value: []byte("x")})
		if err != nil {
			t.Fatal(err)
		}
		seen[r.Partition] = true
	}
	if len(seen) < 2 {
		t.Fatalf("keyless messages used only partitions %v", seen)
	}
}

func TestProducerRecordFeatures(t *testing.T) {
	e := newEnv(t)
	e.topic("f", 1)
	ctx := ctxT(t, 30*time.Second)
	ts := time.UnixMilli(1_700_000_000_123)
	for _, codec := range []client.Codec{client.CompressNone, client.CompressFlate, client.CompressGzip} {
		p := e.c.NewProducer(client.ProducerConfig{Compression: codec})
		big := strings.Repeat("compressible ", 500)
		_, err := p.SendSync(ctx, client.Message{Topic: "f", Manual: true, Partition: 0, Key: []byte("k"), Value: []byte(big), Timestamp: ts,
			Headers: []client.Header{{Key: "h1", Value: []byte("v1")}, {Key: "h2", Value: nil}}})
		if err != nil {
			t.Fatalf("codec %v: %v", codec, err)
		}
		p.Close(ctx)
	}
	if _, err := e.c.NewProducer(client.ProducerConfig{}).SendSync(ctx, client.Message{Topic: "f", Manual: true, Key: []byte("tomb"), Value: nil}); err != nil {
		t.Fatal(err)
	}
	recs := readAll(t, e.c, "f", 0)
	if len(recs) != 4 {
		t.Fatalf("%d records", len(recs))
	}
	for _, r := range recs[:3] {
		if r.Timestamp != ts.UnixMilli() || string(r.Key) != "k" || len(r.Value) != len("compressible ")*500 || len(r.Headers) != 2 || r.Headers[0].Key != "h1" || string(r.Headers[0].Value) != "v1" {
			t.Fatalf("record %+v", r)
		}
	}
	if recs[3].Value != nil || string(recs[3].Key) != "tomb" {
		t.Fatalf("tombstone %+v", recs[3])
	}
}

func TestProducerValidation(t *testing.T) {
	e := newEnv(t)
	e.topic("v", 1)
	ctx := ctxT(t, 20*time.Second)
	p := e.c.NewProducer(client.ProducerConfig{MaxMessageBytes: 1000})
	if err := p.Send(ctx, client.Message{Topic: "v", Value: make([]byte, 2000)}, nil); !errors.Is(err, cluster.ErrMessageTooLarge) {
		t.Fatalf("oversized message: %v", err)
	}
	if err := p.Send(ctx, client.Message{Topic: "bad topic", Value: []byte("x")}, nil); err == nil {
		t.Fatal("invalid topic accepted")
	}
	if _, err := p.SendSync(ctx, client.Message{Topic: "nope", Value: []byte("x")}); err == nil {
		t.Fatal("unknown topic accepted")
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := p.Send(cctx, client.Message{Topic: "v", Value: []byte("x")}, nil); err == nil {
		t.Fatal("cancelled context accepted")
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Send(ctx, client.Message{Topic: "v", Value: []byte("x")}, nil); !errors.Is(err, client.ErrClosed) {
		t.Fatalf("send after close: %v", err)
	}
}

func TestAcksLevels(t *testing.T) {
	e := newEnv(t)
	e.topic("acks", 1)
	ctx := ctxT(t, 30*time.Second)
	for _, a := range []client.Acks{client.AcksNone, client.AcksLeader, client.AcksAll} {
		cfg := client.ProducerConfig{}
		cfg.SetAcks(a)
		p := e.c.NewProducer(cfg)
		r, err := p.SendSync(ctx, client.Message{Topic: "acks", Manual: true, Value: []byte(fmt.Sprint("acks", a))})
		if err != nil {
			t.Fatalf("acks %d: %v", a, err)
		}
		if (a == client.AcksAll) != (r.Offset >= 0) {
			t.Fatalf("acks %d reported offset %d", a, r.Offset)
		}
		p.Close(ctx)
	}
	waitEnd := time.Now().Add(10 * time.Second)
	for {
		end, _ := e.c.ListOffset(ctx, "acks", 0, client.Latest)
		if end == 3 {
			break
		}
		if time.Now().After(waitEnd) {
			t.Fatalf("log end %d, want 3", end)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A response lost after the broker stored the batch: the producer retries. Without
// idempotence the record is stored twice (at least once); with it, once.
func TestRetryAfterLostResponse(t *testing.T) {
	for _, idem := range []bool{false, true} {
		t.Run(fmt.Sprintf("idempotent=%v", idem), func(t *testing.T) {
			e := newEnv(t)
			e.topic("r", 1)
			ctx := ctxT(t, 30*time.Second)
			p := e.c.NewProducer(client.ProducerConfig{Idempotent: idem})
			if _, err := p.SendSync(ctx, client.Message{Topic: "r", Manual: true, Value: []byte("warmup")}); err != nil {
				t.Fatal(err)
			}
			e.proxy.dropNext.Store(true)
			res, err := p.SendSync(ctx, client.Message{Topic: "r", Manual: true, Value: []byte("once?")})
			if err != nil {
				t.Fatal(err)
			}
			recs := readAll(t, e.c, "r", 0)
			var copies int
			t.Logf("log: %d records, result %+v", len(recs), res)
			for _, r := range recs {
				if string(r.Value) == "once?" {
					copies++
				}
			}
			if idem && (copies != 1 || !res.Duplicate) {
				t.Fatalf("idempotent producer: %d copies, duplicate flag %v", copies, res.Duplicate)
			}
			if !idem && copies != 2 {
				t.Fatalf("plain producer: %d copies (a retried, already stored batch is stored again)", copies)
			}
			// The idempotent sequence continues correctly after the dedup.
			if _, err := p.SendSync(ctx, client.Message{Topic: "r", Manual: true, Value: []byte("after")}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestProducerBufferLimitAndBackpressure(t *testing.T) {
	e := newEnv(t)
	e.topic("b", 1)
	ctx := ctxT(t, 30*time.Second)
	p := e.c.NewProducer(client.ProducerConfig{BufferBytes: 4096, MaxMessageBytes: 2000})
	if _, err := p.SendSync(ctx, client.Message{Topic: "b", Manual: true, Value: []byte("warmup")}); err != nil {
		t.Fatal(err)
	}
	e.proxy.stall.Store(true) // the broker answers, but the producer sees nothing
	var accepted int
	var full bool
	var done atomic.Int64
	for i := 0; i < 20; i++ {
		err := p.Send(ctx, client.Message{Topic: "b", Manual: true, Value: make([]byte, 1000)}, func(_ client.Result, err error) {
			if err == nil {
				done.Add(1)
			}
		})
		if errors.Is(err, client.ErrBufferFull) {
			full = true
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		accepted++
	}
	if !full || accepted < 3 || accepted > 5 {
		t.Fatalf("non blocking producer accepted %d messages of 1 KB into a 4 KiB buffer, full=%v", accepted, full)
	}
	e.proxy.stall.Store(false)
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if int(done.Load()) != accepted {
		t.Fatalf("%d of %d delivered", done.Load(), accepted)
	}
	// A blocking producer waits for space instead of failing.
	pb := e.c.NewProducer(client.ProducerConfig{BufferBytes: 4096, MaxMessageBytes: 2000, Block: true})
	e.proxy.stall.Store(true)
	var sent atomic.Int64
	finished := make(chan struct{})
	go func() {
		for i := 0; i < 12; i++ {
			if err := pb.Send(ctx, client.Message{Topic: "b", Manual: true, Value: make([]byte, 1000)}, nil); err != nil {
				return
			}
			sent.Add(1)
		}
		close(finished)
	}()
	time.Sleep(300 * time.Millisecond)
	if s := sent.Load(); s >= 12 || s < 3 {
		t.Fatalf("blocking producer accepted %d of 12 while the broker was stalled", s)
	}
	e.proxy.stall.Store(false)
	select {
	case <-finished:
	case <-time.After(15 * time.Second):
		t.Fatal("blocking producer never resumed")
	}
	if err := pb.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestDeliveryTimeoutReportsError(t *testing.T) {
	e := newEnv(t)
	e.topic("d", 1)
	ctx := ctxT(t, 30*time.Second)
	p := e.c.NewProducer(client.ProducerConfig{Delivery: 800 * time.Millisecond})
	if _, err := p.SendSync(ctx, client.Message{Topic: "d", Manual: true, Value: []byte("warmup")}); err != nil {
		t.Fatal(err)
	}
	e.proxy.blackhole.Store(true)
	_, err := p.SendSync(ctx, client.Message{Topic: "d", Manual: true, Value: []byte("lost")})
	var de *client.DeliveryError
	if err == nil || (!errors.As(err, &de) && !errors.Is(err, context.DeadlineExceeded)) {
		t.Fatalf("expected a delivery error, got %v", err)
	}
	e.proxy.blackhole.Store(false)
	p.Close(ctx)
}

func TestProducerConcurrentSenders(t *testing.T) {
	e := newEnv(t)
	e.topic("c", 4)
	ctx := ctxT(t, 60*time.Second)
	p := e.c.NewProducer(client.ProducerConfig{Idempotent: true, Block: true})
	var wg sync.WaitGroup
	var ok atomic.Int64
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 250; i++ {
				err := p.Send(ctx, client.Message{Topic: "c", Key: []byte(fmt.Sprintf("g%d-%d", g, i%7)), Value: []byte(fmt.Sprintf("%d/%d", g, i))},
					func(_ client.Result, err error) {
						if err == nil {
							ok.Add(1)
						}
					})
				if err != nil {
					t.Error(err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if ok.Load() != 2000 {
		t.Fatalf("%d of 2000 acknowledged", ok.Load())
	}
	seen := map[string]int{}
	for part := int32(0); part < 4; part++ {
		for _, r := range readAll(t, e.c, "c", part) {
			seen[string(r.Value)]++
		}
	}
	if len(seen) != 2000 {
		t.Fatalf("%d distinct values stored", len(seen))
	}
	for v, n := range seen {
		if n != 1 {
			t.Fatalf("%s stored %d times", v, n)
		}
	}
}

// ---- consumer ----

func fill(t *testing.T, e *env, topic string, part int32, n int) {
	t.Helper()
	ctx := ctxT(t, 30*time.Second)
	p := e.c.NewProducer(client.ProducerConfig{Block: true})
	for i := 0; i < n; i++ {
		if err := p.Send(ctx, client.Message{Topic: topic, Manual: true, Partition: part, Value: []byte(fmt.Sprintf("m%04d", i))}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestStandaloneConsumerSeekPausePosition(t *testing.T) {
	e := newEnv(t)
	e.topic("s", 1)
	fill(t, e, "s", 0, 100)
	ctx := ctxT(t, 30*time.Second)
	tp := client.TP{Topic: "s", Partition: 0}
	k, err := e.c.NewConsumer(ctx, client.ConsumerConfig{MaxPollRecords: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close(ctx)
	if _, ok := k.Position(tp); ok {
		t.Fatal("position of an unassigned partition")
	}
	if err := k.Seek(tp, 5); err == nil {
		t.Fatal("seek on an unassigned partition")
	}
	if err := k.Assign(ctx, tp); err != nil {
		t.Fatal(err)
	}
	recs, err := k.Poll(ctx)
	if err != nil || len(recs) == 0 || len(recs) > 10 || recs[0].Offset != 0 {
		t.Fatalf("first poll: %d records, %v", len(recs), err)
	}
	if pos, _ := k.Position(tp); pos != int64(len(recs)) {
		t.Fatalf("position %d after %d records", pos, len(recs))
	}
	if err := k.Seek(tp, 90); err != nil {
		t.Fatal(err)
	}
	recs, err = k.Poll(ctx)
	if err != nil || recs[0].Offset != 90 || string(recs[0].Value) != "m0090" {
		t.Fatalf("after seek: %+v %v", recs, err)
	}
	k.Seek(tp, 0)
	k.Pause(tp)
	pctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	if recs, err := k.Poll(pctx); err == nil && len(recs) > 0 {
		t.Fatalf("a paused partition returned %d records", len(recs))
	}
	cancel()
	k.Resume(tp)
	recs, err = k.Poll(ctx)
	if err != nil || recs[0].Offset != 0 {
		t.Fatalf("after resume: %+v %v", recs, err)
	}
	// Assigning a partition twice or a different set keeps the retained state.
	if err := k.Assign(ctx, tp); err != nil {
		t.Fatal(err)
	}
	if a := k.Assignment(); len(a) != 1 || a[0] != tp {
		t.Fatalf("assignment %v", a)
	}
}

func TestConsumerStartFromLatestAndOffsetReset(t *testing.T) {
	e := newEnv(t)
	e.topic("l", 1)
	fill(t, e, "l", 0, 20)
	ctx := ctxT(t, 30*time.Second)
	tp := client.TP{Topic: "l", Partition: 0}
	k, _ := e.c.NewConsumer(ctx, client.ConsumerConfig{StartFrom: client.Latest})
	defer k.Close(ctx)
	k.Assign(ctx, tp)
	pctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	if recs, _ := k.Poll(pctx); len(recs) > 0 {
		t.Fatalf("a latest consumer saw %d old records", len(recs))
	}
	cancel()
	fill(t, e, "l", 0, 3)
	recs, err := k.Poll(ctx)
	if err != nil || len(recs) == 0 || recs[0].Offset != 20 {
		t.Fatalf("new records: %+v %v", recs, err)
	}
	// Seeking past the end is out of range: the consumer resets to its StartFrom.
	k.Seek(tp, 100000)
	deadline := time.Now().Add(10 * time.Second)
	for k.Resets() == 0 && time.Now().After(deadline) == false {
		time.Sleep(20 * time.Millisecond)
	}
	if k.Resets() == 0 {
		t.Fatal("no offset reset after an out of range seek")
	}
}

func TestConsumerFlowControlWithSmallBuffer(t *testing.T) {
	e := newEnv(t)
	e.topic("fc", 1)
	ctx := ctxT(t, 60*time.Second)
	p := e.c.NewProducer(client.ProducerConfig{Block: true})
	for i := 0; i < 500; i++ {
		p.Send(ctx, client.Message{Topic: "fc", Manual: true, Value: make([]byte, 2000)}, nil)
	}
	p.Close(ctx)
	k, _ := e.c.NewConsumer(ctx, client.ConsumerConfig{BufferBytes: 20 << 10, FetchMaxBytes: 16 << 10, MaxPollRecords: 7})
	defer k.Close(ctx)
	k.Assign(ctx, client.TP{Topic: "fc", Partition: 0})
	var next int64
	for next < 500 {
		recs, err := k.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range recs {
			if r.Offset != next {
				t.Fatalf("offset %d, expected %d", r.Offset, next)
			}
			next++
		}
	}
}

func TestGroupRebalanceListenersCommitAndResume(t *testing.T) {
	e := newEnv(t)
	e.topic("g", 4)
	for p := int32(0); p < 4; p++ {
		fill(t, e, "g", p, 25)
	}
	ctx := ctxT(t, 60*time.Second)
	var mu sync.Mutex
	var events []string
	rec := func(kind string) func([]client.TP) {
		return func(tps []client.TP) {
			mu.Lock()
			events = append(events, fmt.Sprintf("%s:%d", kind, len(tps)))
			mu.Unlock()
		}
	}
	k1, err := e.c.NewConsumer(ctx, client.ConsumerConfig{Group: "grp", Topics: []string{"g"}, SessionTimeout: 3 * time.Second, OnAssigned: rec("assigned"), OnRevoked: rec("revoked")})
	if err != nil {
		t.Fatal(err)
	}
	if len(k1.Assignment()) != 4 || k1.MemberID() == "" {
		t.Fatalf("first member assignment %v", k1.Assignment())
	}
	// Consume and commit a few records from the first member.
	seen := map[client.TP]int64{}
	for total := 0; total < 40; {
		recs, err := k1.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range recs {
			seen[client.TP{Topic: r.Topic, Partition: r.Partition}] = r.Offset + 1
		}
		total += len(recs)
	}
	if err := k1.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// A second member joins: the first one is told its partitions changed.
	k2, err := e.c.NewConsumer(ctx, client.ConsumerConfig{Group: "grp", Topics: []string{"g"}, SessionTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "rebalance to 2+2", func() bool { return len(k1.Assignment()) == 2 && len(k2.Assignment()) == 2 })
	mu.Lock()
	evs := fmt.Sprint(events)
	mu.Unlock()
	if !strings.Contains(evs, "assigned:4") || !strings.Contains(evs, "revoked:") {
		t.Fatalf("listener events %s", evs)
	}
	// Commit offsets are what a new consumer of the group resumes from.
	tps := []client.TP{{Topic: "g", Partition: 0}, {Topic: "g", Partition: 1}, {Topic: "g", Partition: 2}, {Topic: "g", Partition: 3}}
	committed, err := k1.Committed(ctx, tps...)
	if err != nil {
		t.Fatal(err)
	}
	var sum, want int64
	for _, v := range seen {
		want += v
	}
	for _, tp := range tps {
		if committed[tp] != seen[tp] && seen[tp] > 0 {
			t.Fatalf("committed %v, consumed %v", committed, seen)
		}
		if committed[tp] > 0 {
			sum += committed[tp]
		}
	}
	if sum != want || want < 40 {
		t.Fatalf("committed offsets add up to %d, the consumer returned %d records (%v)", sum, want, committed)
	}
	// Closing a member hands its partitions to the other at once.
	k2.Close(ctx)
	waitFor(t, "k1 to own all partitions again", func() bool { return len(k1.Assignment()) == 4 })
	// The remaining member resumes from the committed offsets: the next record of
	// partition p is exactly the one after the commit.
	remaining := map[client.TP]int64{}
	deadline := time.Now().Add(20 * time.Second)
	total := 0
	for total < 100-int(want) && time.Now().Before(deadline) {
		pctx, c := context.WithTimeout(ctx, time.Second)
		recs, _ := k1.Poll(pctx)
		c()
		for _, r := range recs {
			tp := client.TP{Topic: r.Topic, Partition: r.Partition}
			if _, ok := remaining[tp]; !ok && r.Offset != committed[tp] && committed[tp] >= 0 {
				t.Fatalf("%v resumed at %d, committed was %d", tp, r.Offset, committed[tp])
			}
			remaining[tp] = r.Offset + 1
		}
		total += len(recs)
	}
	if total < 100-int(want) {
		t.Fatalf("resumed consumer read %d records, want %d", total, 100-int(want))
	}
	k1.Close(ctx)
	// A stale commit after membership change is rejected with ErrRebalanced.
	kA, _ := e.c.NewConsumer(ctx, client.ConsumerConfig{Group: "stale", Topics: []string{"g"}, SessionTimeout: 3 * time.Second})
	kA.Poll(ctx)
	kB, _ := e.c.NewConsumer(ctx, client.ConsumerConfig{Group: "stale", Topics: []string{"g"}, SessionTimeout: 3 * time.Second})
	defer kB.Close(ctx)
	waitFor(t, "stale group rebalance", func() bool { return len(kB.Assignment()) == 2 })
	err = kA.CommitOffsets(ctx, map[client.TP]int64{{Topic: "g", Partition: 0}: 1})
	kA.Close(ctx)
	if err != nil && !errors.Is(err, client.ErrRebalanced) {
		t.Fatalf("stale commit: %v", err)
	}
}

func TestConsumerConfigErrors(t *testing.T) {
	e := newEnv(t)
	ctx := ctxT(t, 10*time.Second)
	if _, err := e.c.NewConsumer(ctx, client.ConsumerConfig{Topics: []string{"x"}}); err == nil {
		t.Fatal("topics without a group accepted")
	}
	k, err := e.c.NewConsumer(ctx, client.ConsumerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Poll(ctx); !errors.Is(err, client.ErrClosed) {
		t.Fatalf("poll after close: %v", err)
	}
	k.Close(ctx)
	e.topic("x", 1)
	g, _ := e.c.NewConsumer(ctx, client.ConsumerConfig{Group: "gx", Topics: []string{"x"}})
	defer g.Close(ctx)
	if err := g.Assign(ctx, client.TP{Topic: "x"}); err == nil {
		t.Fatal("Assign on a group managed consumer accepted")
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestSortedAssignmentHelper(t *testing.T) {
	// Assignment returns sorted partitions (stable for callers that diff them).
	e := newEnv(t)
	e.topic("o", 5)
	ctx := ctxT(t, 10*time.Second)
	k, _ := e.c.NewConsumer(ctx, client.ConsumerConfig{})
	defer k.Close(ctx)
	k.Assign(ctx, client.TP{Topic: "o", Partition: 4}, client.TP{Topic: "o", Partition: 1}, client.TP{Topic: "o", Partition: 3})
	a := k.Assignment()
	if !sort.SliceIsSorted(a, func(i, j int) bool { return a[i].Partition < a[j].Partition }) || len(a) != 3 {
		t.Fatalf("%v", a)
	}
}

// A delivery timeout leaves the fate of an idempotent batch unknown: the broker
// may have stored it although every response was lost. The next batch must not
// reuse that batch's sequence numbers, or a broker that did store it takes the
// new batch for a retry, answers success with Duplicate set, and drops it.
func TestIdempotentSequenceAfterDeliveryTimeout(t *testing.T) {
	e := newEnv(t)
	e.topic("seq", 1)
	ctx := ctxT(t, 30*time.Second)
	p := e.c.NewProducer(client.ProducerConfig{Idempotent: true, Delivery: 800 * time.Millisecond})
	if _, err := p.SendSync(ctx, client.Message{Topic: "seq", Manual: true, Value: []byte("warmup")}); err != nil {
		t.Fatal(err)
	}
	e.proxy.blackhole.Store(true)
	_, err := p.SendSync(ctx, client.Message{Topic: "seq", Manual: true, Value: []byte("unknown-fate")})
	if err == nil {
		t.Fatal("expected a delivery error while every response is swallowed")
	}
	e.proxy.blackhole.Store(false)
	res, err := p.SendSync(ctx, client.Message{Topic: "seq", Manual: true, Value: []byte("next")})
	if err != nil {
		t.Fatal(err)
	}
	recs := readAll(t, e.c, "seq", 0)
	var next int
	for _, r := range recs {
		if string(r.Value) == "next" {
			next++
		}
	}
	if next != 1 || res.Duplicate {
		t.Fatalf("an acknowledged message is missing: stored %d copies of it, result %+v, log %d records", next, res, len(recs))
	}
	p.Close(ctx)
}

// Commit stores the consumer's position. After a Seek backwards the position is
// below what was committed before; Commit used to skip it, so a replay that was
// committed and then crashed resumed from the old, later offset.
func TestCommitAfterSeekBackwardsStoresThePosition(t *testing.T) {
	e := newEnv(t)
	e.topic("sk", 1)
	fill(t, e, "sk", 0, 10)
	ctx := ctxT(t, 30*time.Second)
	tp := client.TP{Topic: "sk", Partition: 0}
	k, err := e.c.NewConsumer(ctx, client.ConsumerConfig{Group: "gsk"})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close(ctx)
	if err := k.Assign(ctx, tp); err != nil {
		t.Fatal(err)
	}
	for got := 0; got < 10; {
		recs, err := k.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got += len(recs)
	}
	if err := k.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := k.Seek(tp, 3); err != nil {
		t.Fatal(err)
	}
	if err := k.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	c, err := k.Committed(ctx, tp)
	if err != nil {
		t.Fatal(err)
	}
	if c[tp] != 3 {
		t.Fatalf("committed %d after seeking back to 3 and committing", c[tp])
	}
}
