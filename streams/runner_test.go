package streams_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"streamforge/client"
	"streamforge/internal/node"
	"streamforge/streams"
)

func broker(t *testing.T) *client.Client {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	n, err := node.Start(node.Config{ID: 1, Listen: addr, DataDir: t.TempDir(), AllowAnonymous: true, TickInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, c := context.WithTimeout(context.Background(), 5*time.Second)
		n.Stop(ctx)
		c()
	})
	cl, err := client.New(client.Config{Brokers: []string{addr}, RequestTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func topic(t *testing.T, cl *client.Client, name string, parts int32, compact bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		err := cl.CreateTopic(ctx, name, client.TopicConfig{Partitions: parts, ReplicationFactor: 1, Compact: compact})
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type click struct {
	User string `json:"user"`
	TS   int64  `json:"ts"`
}

// produce writes events with explicit event times. key is the user.
func produce(t *testing.T, cl *client.Client, topicName string, evs []click) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p := cl.NewProducer(client.ProducerConfig{Block: true})
	for _, e := range evs {
		b, _ := json.Marshal(e)
		if err := p.Send(ctx, client.Message{Topic: topicName, Key: []byte(e.User), Value: b, Timestamp: time.UnixMilli(e.TS)}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func countJob() *streams.WindowedJob[string, click, int64] {
	return &streams.WindowedJob[string, click, int64]{
		Windower: streams.NewWindower[string, click, int64](streams.WindowConfig{Assigner: streams.Tumbling(100 * time.Millisecond)}, streams.Count[click]()),
		Decode: func(r client.Record) (string, click, int64, error) {
			var c click
			if err := json.Unmarshal(r.Value, &c); err != nil {
				return "", c, streams.NoTime, err
			}
			return c.User, c, c.TS, nil
		},
		Encode: func(o streams.Output[string, int64]) (client.Message, error) {
			return client.Message{Topic: "counts", Key: []byte(fmt.Sprintf("%s|%d|%d", o.Key, o.Window.Start, o.Window.End)), Value: []byte(strconv.FormatInt(o.Value, 10))}, nil
		},
	}
}

// readAll returns the last value per key of a topic (what a compacted topic
// converges to) and the number of records read.
func readAll(t *testing.T, cl *client.Client, name string) (map[string]string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	n, err := cl.PartitionCount(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	total := 0
	for p := 0; p < n; p++ {
		end, err := cl.ListOffset(ctx, name, int32(p), client.Latest)
		if err != nil {
			t.Fatal(err)
		}
		k, _ := cl.NewConsumer(ctx, client.ConsumerConfig{})
		k.Assign(ctx, client.TP{Topic: name, Partition: int32(p)})
		for pos := int64(0); pos < end; {
			recs, err := k.Poll(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range recs {
				pos = r.Offset + 1
				out[string(r.Key)] = string(r.Value)
				total++
			}
		}
		k.Close(ctx)
	}
	return out, total
}

func startRunner(t *testing.T, cfg streams.Config, p streams.Processor) (*streams.Runner, context.CancelFunc, chan error) {
	t.Helper()
	r, err := streams.NewRunner(cfg, p)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	t.Cleanup(cancel)
	return r, cancel, done
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// events: three users, event times out of order within 40 ms, windows of 100 ms.
func sampleEvents() ([]click, map[string]string) {
	var evs []click
	want := map[string]string{}
	counts := map[string]int{}
	users := []string{"ann", "bob", "cy"}
	for i := 0; i < 300; i++ {
		ts := int64(10000 + i*3 - (i%5)*8) // disorder up to 32 ms
		u := users[i%3]
		evs = append(evs, click{u, ts})
		counts[fmt.Sprintf("%s|%d|%d", u, ts/100*100, ts/100*100+100)]++
	}
	for k, v := range counts {
		want[k] = strconv.Itoa(v)
	}
	return evs, want
}

// sentinels write one far-future event to every partition: the watermark is the
// minimum over partitions, so each of them has to move for windows to close.
func sentinels(t *testing.T, cl *client.Client, name string, parts int, ts int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	p := cl.NewProducer(client.ProducerConfig{})
	for i := 0; i < parts; i++ {
		b, _ := json.Marshal(click{"zed", ts})
		if _, err := p.SendSync(ctx, client.Message{Topic: name, Partition: int32(i), Manual: true, Key: []byte("zed"), Value: b, Timestamp: time.UnixMilli(ts)}); err != nil {
			t.Fatal(err)
		}
	}
	p.Close(ctx)
}

func TestRunnerWindowedCountEndToEnd(t *testing.T) {
	cl := broker(t)
	topic(t, cl, "clicks", 3, false)
	topic(t, cl, "counts", 1, true)
	topic(t, cl, "dead", 1, false)
	evs, want := sampleEvents()
	produce(t, cl, "clicks", evs)
	sentinels(t, cl, "clicks", 3, 20000)
	// A record that cannot be decoded goes to the dead letter topic.
	pctx, c := context.WithTimeout(context.Background(), 10*time.Second)
	pr := cl.NewProducer(client.ProducerConfig{})
	pr.SendSync(pctx, client.Message{Topic: "clicks", Key: []byte("x"), Value: []byte("not json")})
	pr.Close(pctx)
	c()

	r, cancel, done := startRunner(t, streams.Config{Client: cl, Job: "clickcount", Topics: []string{"clicks"}, DeadLetterTopic: "dead",
		OutOfOrderness: 50 * time.Millisecond, CheckpointEvery: 100}, countJob())
	waitFor(t, "all input processed", func() bool { return r.Stats().Processed >= int64(len(evs)+4) })
	waitFor(t, "output complete", func() bool {
		got, _ := readAll(t, cl, "counts")
		for k, v := range want {
			if got[k] != v {
				return false
			}
		}
		return true
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	got, _ := readAll(t, cl, "counts")
	for k, v := range want {
		if got[k] != v {
			t.Errorf("window %s: got %q want %s", k, got[k], v)
		}
	}
	dead, _ := readAll(t, cl, "dead")
	if len(dead) != 1 || dead["x"] != "not json" {
		t.Fatalf("dead letter topic: %v", dead)
	}
	st := r.Stats()
	if st.DeadLettered != 1 || st.Checkpoints < 3 || st.Late != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestRunnerLateEventsGoToDeadLetterTopic(t *testing.T) {
	cl := broker(t)
	topic(t, cl, "in", 1, false)
	topic(t, cl, "counts", 1, true)
	topic(t, cl, "late", 1, false)
	produce(t, cl, "in", []click{{"a", 1000}, {"a", 1050}, {"a", 1500}, {"a", 1020}, {"a", 1600}})
	r, cancel, done := startRunner(t, streams.Config{Client: cl, Job: "latejob", Topics: []string{"in"}, DeadLetterTopic: "late", CheckpointEvery: 2}, countJob())
	waitFor(t, "processing", func() bool { return r.Stats().Processed == 5 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if st := r.Stats(); st.Late != 1 || st.DeadLettered != 1 {
		t.Fatalf("stats %+v", st)
	}
	late, _ := readAll(t, cl, "late")
	if len(late) != 1 {
		t.Fatalf("late topic %v", late)
	}
	got, _ := readAll(t, cl, "counts")
	if got["a|1000|1100"] != "2" {
		t.Fatalf("the late event must not change the closed window: %v", got)
	}
}

// failAfter wraps a processor and fails the run after n records, as a crash.
type failAfter struct {
	streams.Processor
	n, seen int
}

func (f *failAfter) Process(rec client.Record, out streams.Emitter) (int64, error) {
	f.seen++
	if f.seen > f.n {
		return streams.NoTime, errors.New("simulated crash")
	}
	return f.Processor.Process(rec, out)
}

func TestRunnerResumesFromCheckpointAfterCrash(t *testing.T) {
	cl := broker(t)
	topic(t, cl, "clicks", 3, false)
	topic(t, cl, "counts", 1, true)
	evs, want := sampleEvents()
	produce(t, cl, "clicks", evs)
	sentinels(t, cl, "clicks", 3, 20000)
	cfg := streams.Config{Client: cl, Job: "crashy", Topics: []string{"clicks"}, OutOfOrderness: 50 * time.Millisecond, CheckpointEvery: 40}

	r1, err := streams.NewRunner(cfg, &failAfter{Processor: countJob(), n: 150})
	if err != nil {
		t.Fatal(err)
	}
	if err := r1.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "simulated crash") {
		t.Fatalf("first run: %v", err)
	}
	if r1.Stats().Checkpoints == 0 {
		t.Fatal("no checkpoint before the crash")
	}
	r2, cancel, done := startRunner(t, cfg, countJob())
	waitFor(t, "second run to finish the input", func() bool {
		got, _ := readAll(t, cl, "counts")
		for k, v := range want {
			if got[k] != v {
				return false
			}
		}
		return true
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	st := r2.Stats()
	if !st.Restored {
		t.Fatal("second run did not restore a checkpoint")
	}
	// The restored run reprocessed less than the whole input.
	if st.Processed >= int64(len(evs)+3) {
		t.Fatalf("second run processed %d records, expected fewer than %d after restoring", st.Processed, len(evs)+3)
	}
	got, _ := readAll(t, cl, "counts")
	for k, v := range want {
		if got[k] != v {
			t.Errorf("window %s: got %q want %s", k, got[k], v)
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok && !strings.HasPrefix(k, "zed") {
			t.Errorf("unexpected window %s", k)
		}
	}
}

func TestRunnerReplayRecomputesFromEarliest(t *testing.T) {
	cl := broker(t)
	topic(t, cl, "clicks", 1, false)
	topic(t, cl, "counts", 1, true)
	evs, want := sampleEvents()
	produce(t, cl, "clicks", evs)
	sentinels(t, cl, "clicks", 1, 20000)
	cfg := streams.Config{Client: cl, Job: "replayer", Topics: []string{"clicks"}, OutOfOrderness: 50 * time.Millisecond, CheckpointEvery: 50}
	r, cancel, done := startRunner(t, cfg, countJob())
	waitFor(t, "first run", func() bool { return r.Stats().Processed >= int64(len(evs)+1) })
	cancel()
	<-done
	cfg.Replay = true
	r2, cancel2, done2 := startRunner(t, cfg, countJob())
	waitFor(t, "replay", func() bool { return r2.Stats().Processed >= int64(len(evs)+1) })
	cancel2()
	if err := <-done2; err != nil {
		t.Fatal(err)
	}
	if r2.Stats().Restored {
		t.Fatal("a replay must not restore state")
	}
	got, total := readAll(t, cl, "counts")
	for k, v := range want {
		if got[k] != v {
			t.Errorf("window %s: got %q want %s", k, got[k], v)
		}
	}
	if total < 2*len(want) {
		t.Fatalf("replay should have produced the results again (%d records for %d windows)", total, len(want))
	}
}

func TestRunnerBackpressureBoundsBufferedOutput(t *testing.T) {
	cl := broker(t)
	topic(t, cl, "clicks", 1, false)
	topic(t, cl, "counts", 1, true)
	// 500 distinct keys per window produce many small outputs that cannot fit a
	// 1 KiB producer buffer at once.
	var evs []click
	for i := 0; i < 500; i++ {
		evs = append(evs, click{fmt.Sprintf("user-%04d", i), 1000})
	}
	evs = append(evs, click{"zed", 9000})
	produce(t, cl, "clicks", evs)
	r, cancel, done := startRunner(t, streams.Config{Client: cl, Job: "bp", Topics: []string{"clicks"}, ProducerBufferBytes: 1024, CheckpointEvery: 100}, countJob())
	waitFor(t, "all 500 results", func() bool {
		got, _ := readAll(t, cl, "counts")
		return len(got) >= 500
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if st := r.Stats(); st.BackpressureWaits == 0 || st.Emitted < 500 {
		t.Fatalf("expected backpressure waits with a 1 KiB buffer: %+v", st)
	}
}

func TestRunnerRejectsBadConfigAndMissingTopics(t *testing.T) {
	cl := broker(t)
	if _, err := streams.NewRunner(streams.Config{}, countJob()); err == nil {
		t.Fatal("empty config accepted")
	}
	if _, err := streams.NewRunner(streams.Config{Client: cl, Job: "j", Topics: []string{"x"}}, nil); err == nil {
		t.Fatal("nil processor accepted")
	}
	r, _ := streams.NewRunner(streams.Config{Client: cl, Job: "j", Topics: []string{"nonexistent"}}, countJob())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := r.Run(ctx); err == nil || !strings.Contains(err.Error(), "nonexistent") {
		t.Fatalf("missing source topic: %v", err)
	}
}

func TestProcessErrorWithoutDeadLetterEndsRun(t *testing.T) {
	cl := broker(t)
	topic(t, cl, "in", 1, false)
	pctx, c := context.WithTimeout(context.Background(), 10*time.Second)
	defer c()
	pr := cl.NewProducer(client.ProducerConfig{})
	pr.SendSync(pctx, client.Message{Topic: "in", Value: []byte("garbage")})
	pr.Close(pctx)
	r, _ := streams.NewRunner(streams.Config{Client: cl, Job: "strict", Topics: []string{"in"}}, countJob())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := r.Run(ctx); err == nil || !strings.Contains(err.Error(), "offset 0") {
		t.Fatalf("run: %v", err)
	}
}
