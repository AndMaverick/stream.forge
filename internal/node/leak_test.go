package node_test

import (
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"streamforge/client"
)

func openFDs(t *testing.T) int {
	t.Helper()
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skip("no /proc/self/fd")
	}
	return len(ents)
}

// ours lists goroutines whose stack mentions this module, other than the test's
// own, so that the failure message names what leaked.
func ours() []string {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	var out []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "streamforge/") && !strings.Contains(g, "leak_test.go") && !strings.Contains(g, "testing.tRunner") {
			out = append(out, g)
		}
	}
	return out
}

// After a whole cluster is stopped and its clients are closed, no goroutine of
// this module and no file descriptor opened by it may remain: brokers, peer
// links, connection readers and writers, the HTTP servers, partition logs and
// write-ahead logs, client producers, consumers and heartbeat loops.
func TestStopAndCloseReleaseGoroutinesAndFileDescriptors(t *testing.T) {
	runtime.GC()
	time.Sleep(200 * time.Millisecond)
	baseG, baseFD := runtime.NumGoroutine(), openFDs(t)

	func() {
		tc := startCluster(t, 3, testAuth(), nil, nil, nil)
		c := tc.client("admin", "admin-secret-1", nil)
		ctx := ctxT(t, 60*time.Second)
		for {
			err := c.CreateTopic(ctx, "app.leak", client.TopicConfig{Partitions: 2, ReplicationFactor: 3})
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("create topic: %v", err)
			}
			time.Sleep(50 * time.Millisecond)
		}
		p := c.NewProducer(client.ProducerConfig{Idempotent: true})
		for i := 0; i < 50; i++ {
			if _, err := p.SendSync(ctx, client.Message{Topic: "app.leak", Value: []byte("x"), Key: []byte{byte(i)}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := p.Close(ctx); err != nil {
			t.Fatal(err)
		}
		k, err := c.NewConsumer(ctx, client.ConsumerConfig{Group: "leak", Topics: []string{"app.leak"}, SessionTimeout: 3 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		got := 0
		for got < 50 {
			recs, err := k.Poll(ctx)
			if err != nil {
				t.Fatal(err)
			}
			got += len(recs)
		}
		if err := k.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if err := k.Close(ctx); err != nil {
			t.Fatal(err)
		}
		c.Close()
		for id := range tc.nodes {
			tc.stop(id)
		}
	}()

	deadline := time.Now().Add(10 * time.Second)
	var g, fd int
	for {
		runtime.GC()
		g, fd = runtime.NumGoroutine(), openFDs(t)
		if g <= baseG && fd <= baseFD {
			return
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Errorf("after stopping: %d goroutines (was %d), %d file descriptors (was %d)", g, baseG, fd, baseFD)
	for _, s := range ours() {
		t.Logf("goroutine still running:\n%s", s)
	}
}
