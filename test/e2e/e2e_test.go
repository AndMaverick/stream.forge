// Package e2e tests stream.forge as separate operating system processes: real
// streamforged binaries, real TCP, real SIGKILL, restarts over the same data.
package e2e

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"streamforge/client"
	"streamforge/internal/proctest"
)

var race = false // set by the race build tag file

func cluster(t *testing.T, n int) (*proctest.Cluster, *client.Client) {
	t.Helper()
	if testing.Short() {
		t.Skip("multi-process test skipped in -short mode")
	}
	bin, err := proctest.Binary(race)
	if err != nil {
		t.Fatal(err)
	}
	c, err := proctest.Start(bin, n)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			for _, p := range c.Brokers {
				t.Log(c.Tail(p.ID))
			}
		}
		c.Close()
	})
	cl, err := c.Client()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return c, cl
}

// waitLeader waits until the partition has a leader and returns it.
func waitLeader(t *testing.T, c *proctest.Cluster, cl *client.Client, topic string, part int32) int32 {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		lead, err := c.LeaderOf(ctx, cl, topic, part)
		cancel()
		if err == nil && lead > 0 {
			return lead
		}
		if time.Now().After(deadline) {
			t.Fatalf("no leader for %s/%d: %v", topic, part, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func createTopic(t *testing.T, cl *client.Client, name string, parts, rf int32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for {
		err := cl.CreateTopic(ctx, name, client.TopicConfig{Partitions: parts, ReplicationFactor: rf})
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("create topic: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// acked records every message the cluster acknowledged.
type acked struct {
	mu   sync.Mutex
	vals map[string]client.Result // value -> result
	fail atomic.Int64
	ok   atomic.Int64
}

func newAcked() *acked { return &acked{vals: map[string]client.Result{}} }

func (a *acked) send(ctx context.Context, p *client.Producer, topic string, i int) error {
	v := fmt.Sprintf("value-%08d", i)
	return p.Send(ctx, client.Message{Topic: topic, Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte(v)}, func(r client.Result, err error) {
		if err != nil {
			a.fail.Add(1)
			return
		}
		a.ok.Add(1)
		a.mu.Lock()
		a.vals[v] = r
		a.mu.Unlock()
	})
}

// verify reads every partition from the earliest offset to its end and checks
// that every acknowledged message is present, at the offset it was acknowledged
// at, and that no partition holds the same offset twice. It returns the number
// of duplicate copies found (messages whose delivery was retried).
func verify(t *testing.T, cl *client.Client, topic string, a *acked) (total, dups int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	n, err := cl.PartitionCount(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	atOffset := map[string]int64{}
	for p := 0; p < n; p++ {
		var end int64
		for {
			end, err = cl.ListOffset(ctx, topic, int32(p), client.Latest)
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("list offsets: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
		}
		k, err := cl.NewConsumer(ctx, client.ConsumerConfig{ClientID: "verify"})
		if err != nil {
			t.Fatal(err)
		}
		tp := client.TP{Topic: topic, Partition: int32(p)}
		if err := k.Assign(ctx, tp); err != nil {
			t.Fatal(err)
		}
		var next int64
		for next < end {
			recs, err := k.Poll(ctx)
			if err != nil {
				t.Fatalf("poll partition %d at %d of %d: %v", p, next, end, err)
			}
			for _, r := range recs {
				if r.Offset != next {
					t.Fatalf("partition %d: offset %d where %d was expected (gap or reorder)", p, r.Offset, next)
				}
				next++
				v := string(r.Value)
				seen[v]++
				total++
				atOffset[fmt.Sprintf("%s/%d/%d", v, p, r.Offset)] = r.Offset
			}
		}
		k.Close(ctx)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	missing := 0
	for v, r := range a.vals {
		if seen[v] == 0 {
			missing++
			if missing <= 5 {
				t.Errorf("acknowledged %s (partition %d offset %d) is missing from the log", v, r.Partition, r.Offset)
			}
			continue
		}
		if _, ok := atOffset[fmt.Sprintf("%s/%d/%d", v, r.Partition, r.Offset)]; !ok {
			t.Errorf("%s was acknowledged at partition %d offset %d but is stored elsewhere", v, r.Partition, r.Offset)
		}
	}
	if missing > 0 {
		t.Fatalf("%d of %d acknowledged messages were lost", missing, len(a.vals))
	}
	for _, c := range seen {
		if c > 1 {
			dups += c - 1
		}
	}
	return total, dups
}

func newProducer(cl *client.Client) *client.Producer {
	return cl.NewProducer(client.ProducerConfig{Block: true, Delivery: 60 * time.Second, Linger: 2 * time.Millisecond, BufferBytes: 4 << 20})
}

// TestProducerToClusterToConsumer is the complete path in one test: three
// broker processes, a topic with replication factor 3, a producer, a consumer
// group, committed offsets and a restart of the group.
func TestProducerToClusterToConsumer(t *testing.T) {
	_, cl := cluster(t, 3)
	createTopic(t, cl, "orders", 3, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	a := newAcked()
	p := newProducer(cl)
	const n = 1000
	for i := 0; i < n; i++ {
		if err := a.send(ctx, p, "orders", i); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if a.ok.Load() != n || a.fail.Load() != 0 {
		t.Fatalf("acked %d failed %d", a.ok.Load(), a.fail.Load())
	}
	// A consumer group of two members reads everything exactly as a partition union.
	got := map[string]bool{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	done := make(chan struct{})
	var count atomic.Int64
	for m := 0; m < 2; m++ {
		k, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "billing", Topics: []string{"orders"}, ClientID: fmt.Sprintf("member-%d", m)})
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer k.Close(context.Background())
			for {
				pctx, c := context.WithTimeout(ctx, 500*time.Millisecond)
				recs, err := k.Poll(pctx)
				c()
				if err != nil && ctx.Err() != nil {
					return
				}
				mu.Lock()
				for _, r := range recs {
					got[string(r.Value)] = true
				}
				mu.Unlock()
				count.Add(int64(len(recs)))
				if len(recs) > 0 {
					if err := k.Commit(ctx); err != nil && !errors.Is(err, client.ErrRebalanced) {
						t.Errorf("commit: %v", err)
					}
				}
				select {
				case <-done:
					return
				default:
				}
			}
		}()
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		mu.Lock()
		l := len(got)
		mu.Unlock()
		if l >= n || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	close(done)
	wg.Wait()
	if len(got) != n {
		t.Fatalf("group consumed %d distinct messages of %d", len(got), n)
	}
	total, dups := verify(t, cl, "orders", a)
	if total != n || dups != 0 {
		t.Fatalf("log holds %d records with %d duplicates, want %d and 0", total, dups, n)
	}
}

// TestSIGKILLLeaderMidWrite kills the leader of a partition with SIGKILL while a
// producer is writing, keeps writing through the failover, restarts the killed
// broker over its data and checks every acknowledged message.
func TestSIGKILLLeaderMidWrite(t *testing.T) {
	c, cl := cluster(t, 3)
	createTopic(t, cl, "kill", 3, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	a := newAcked()
	p := newProducer(cl)
	const n = 3000
	killed := int32(0)
	var killAt time.Time
	for i := 0; i < n; i++ {
		if i == 1000 {
			// Kill while acknowledged writes exist and more are in flight.
			for w := time.Now(); a.ok.Load() < 300 && time.Since(w) < 10*time.Second; {
				time.Sleep(5 * time.Millisecond)
			}
			lead := waitLeader(t, c, cl, "kill", 0)
			killAt = time.Now()
			if err := c.Kill(lead); err != nil {
				t.Fatal(err)
			}
			killed = lead
			t.Logf("SIGKILL sent to broker %d (leader of kill/0) after %d sends, %d acked", lead, i, a.ok.Load())
		}
		if err := a.send(ctx, p, "kill", i); err != nil {
			t.Fatal(err)
		}
		if i%100 == 0 {
			time.Sleep(5 * time.Millisecond)
		}
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("producer finished %s after the kill: %d acked, %d failed", time.Since(killAt).Round(time.Millisecond), a.ok.Load(), a.fail.Load())
	if a.ok.Load() < n/2 {
		t.Fatalf("only %d of %d acknowledged; the cluster did not keep serving after losing one broker", a.ok.Load(), n)
	}
	if err := c.Restart(killed); err != nil {
		t.Fatal(err)
	}
	rctx, rc := context.WithTimeout(ctx, 60*time.Second)
	defer rc()
	t0 := time.Now()
	if err := c.WaitReady(rctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("killed broker %d ready again %s after restart", killed, time.Since(t0).Round(time.Millisecond))
	total, dups := verify(t, cl, "kill", a)
	t.Logf("log holds %d records (%d retried duplicates) for %d acknowledged", total, dups, a.ok.Load())
	awaitCaughtUp(t, c, cl, killed, "kill", 3)
}

// awaitCaughtUp waits until the restarted broker's replicas hold the same log
// end as the other brokers' replicas of the same partitions.
func awaitCaughtUp(t *testing.T, c *proctest.Cluster, cl *client.Client, id int32, topic string, parts int) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		ends := map[int32]map[int32]int64{}
		for _, p := range c.Brokers {
			if !p.Alive() {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			st, err := cl.Status(ctx, p.Addr)
			cancel()
			if err != nil {
				continue
			}
			ends[p.ID] = map[int32]int64{}
			for _, ps := range st.Partitions {
				if ps.TP.Topic == topic {
					ends[p.ID][ps.TP.Partition] = ps.LogEnd
				}
			}
		}
		ok := len(ends) == len(c.Brokers)
		for part := int32(0); ok && part < int32(parts); part++ {
			ref, have := ends[c.Brokers[0].ID][part]
			if !have {
				ok = false
			}
			for _, e := range ends {
				if v, h := e[part]; !h || v != ref {
					ok = false
				}
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("replicas did not converge: %v", ends)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestSIGKILLWholeCluster kills every broker at once after acknowledged writes
// and checks that a restart recovers all of them from disk.
func TestSIGKILLWholeCluster(t *testing.T) {
	c, cl := cluster(t, 3)
	createTopic(t, cl, "all", 2, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	a := newAcked()
	p := newProducer(cl)
	for i := 0; i < 800; i++ {
		if err := a.send(ctx, p, "all", i); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if a.ok.Load() != 800 {
		t.Fatalf("acked %d failed %d", a.ok.Load(), a.fail.Load())
	}
	for _, b := range c.Brokers {
		if err := c.Kill(b.ID); err != nil {
			t.Fatal(err)
		}
	}
	t0 := time.Now()
	for _, b := range c.Brokers {
		if err := c.Restart(b.ID); err != nil {
			t.Fatal(err)
		}
	}
	rctx, rc := context.WithTimeout(ctx, 60*time.Second)
	defer rc()
	if err := c.WaitReady(rctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("whole cluster ready %s after SIGKILL of all three brokers", time.Since(t0).Round(time.Millisecond))
	total, dups := verify(t, cl, "all", a)
	if total != 800 || dups != 0 {
		t.Fatalf("after full restart the log holds %d records with %d duplicates, want 800 and 0", total, dups)
	}
	// The cluster accepts new writes after recovery.
	p2 := newProducer(cl)
	for i := 800; i < 900; i++ {
		if err := a.send(ctx, p2, "all", i); err != nil {
			t.Fatal(err)
		}
	}
	if err := p2.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if total, _ := verify(t, cl, "all", a); total != 900 {
		t.Fatalf("log holds %d after new writes, want 900", total)
	}
}

// TestRollingSIGKILL kills and restarts each broker in turn while a producer
// keeps writing; at most one broker is down at any moment.
func TestRollingSIGKILL(t *testing.T) {
	c, cl := cluster(t, 3)
	createTopic(t, cl, "roll", 3, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	a := newAcked()
	p := newProducer(cl)
	stop := make(chan struct{})
	var sent atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := a.send(ctx, p, "roll", i); err != nil {
				t.Errorf("send: %v", err)
				return
			}
			sent.Add(1)
			time.Sleep(time.Millisecond)
		}
	}()
	for _, b := range c.Brokers {
		time.Sleep(1500 * time.Millisecond)
		if err := c.Kill(b.ID); err != nil {
			t.Fatal(err)
		}
		time.Sleep(1000 * time.Millisecond)
		if err := c.Restart(b.ID); err != nil {
			t.Fatal(err)
		}
		rctx, rc := context.WithTimeout(ctx, 60*time.Second)
		err := c.WaitReady(rctx)
		rc()
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("broker %d killed and restarted; %d sent, %d acked, %d failed so far", b.ID, sent.Load(), a.ok.Load(), a.fail.Load())
	}
	time.Sleep(1500 * time.Millisecond)
	close(stop)
	wg.Wait()
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	total, dups := verify(t, cl, "roll", a)
	t.Logf("sent %d, acked %d, failed %d; log holds %d records (%d retried duplicates)", sent.Load(), a.ok.Load(), a.fail.Load(), total, dups)
	awaitCaughtUp(t, c, cl, 0, "roll", 3)
}

// TestGracefulStopKeepsData stops a broker with SIGTERM and checks that it
// exits cleanly and that the cluster has all data after it returns.
func TestGracefulStopKeepsData(t *testing.T) {
	c, cl := cluster(t, 3)
	createTopic(t, cl, "term", 1, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	a := newAcked()
	p := newProducer(cl)
	for i := 0; i < 300; i++ {
		a.send(ctx, p, "term", i)
	}
	p.Flush(ctx)
	lead := waitLeader(t, c, cl, "term", 0)
	t0 := time.Now()
	if err := c.Term(lead, 20*time.Second); err != nil {
		t.Fatal(err)
	}
	t.Logf("leader %d stopped on SIGTERM in %s", lead, time.Since(t0).Round(time.Millisecond))
	for i := 300; i < 400; i++ {
		if err := a.send(ctx, p, "term", i); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Restart(lead); err != nil {
		t.Fatal(err)
	}
	rctx, rc := context.WithTimeout(ctx, 60*time.Second)
	defer rc()
	if err := c.WaitReady(rctx); err != nil {
		t.Fatal(err)
	}
	if a.ok.Load() != 400 {
		t.Fatalf("acked %d failed %d of 400", a.ok.Load(), a.fail.Load())
	}
	verify(t, cl, "term", a)
	awaitCaughtUp(t, c, cl, lead, "term", 1)
}
