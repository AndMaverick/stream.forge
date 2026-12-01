// Command sfbench measures stream.forge on a cluster of real broker processes
// started on this machine: producer and consumer throughput, commit latency
// (the latency a producer sees with acks=all, which includes replication),
// end to end latency and recovery times after SIGKILL. It records the hardware,
// the load average before and after each scenario and its parameters in a JSON
// results file, so that a number can always be traced to the conditions it was
// measured under.
//
//	go run ./bench/sfbench -out bench/results/run.json
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"streamforge/client"
	"streamforge/internal/proctest"
)

type Env struct {
	Timestamp   string `json:"timestamp"`
	GoVersion   string `json:"go_version"`
	GOOS        string `json:"goos"`
	GOARCH      string `json:"goarch"`
	NumCPU      int    `json:"num_cpu"`
	GOMAXPROCS  int    `json:"gomaxprocs"`
	CPUModel    string `json:"cpu_model"`
	MemTotalMB  int    `json:"mem_total_mb"`
	Kernel      string `json:"kernel"`
	Commit      string `json:"git_commit"`
	Dirty       bool   `json:"git_dirty"`
	DataDirFS   string `json:"data_dir_fs"`
	Brokers     int    `json:"brokers"`
	Topology    string `json:"topology"`
	SharedHost  string `json:"note"`
	LoadAtStart string `json:"loadavg_at_start"`
}

type Result struct {
	Scenario   string             `json:"scenario"`
	Params     map[string]any     `json:"params"`
	Metrics    map[string]float64 `json:"metrics"`
	LoadBefore string             `json:"loadavg_before"`
	LoadAfter  string             `json:"loadavg_after"`
	Notes      string             `json:"notes,omitempty"`
}

type Report struct {
	Env     Env      `json:"environment"`
	Results []Result `json:"results"`
}

func loadavg() string {
	b, _ := os.ReadFile("/proc/loadavg")
	f := strings.Fields(string(b))
	if len(f) >= 3 {
		return strings.Join(f[:3], " ")
	}
	return "unknown"
}

func sh(name string, args ...string) string {
	b, err := exec.Command(name, args...).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func environment(brokers int) Env {
	e := Env{Timestamp: time.Now().UTC().Format(time.RFC3339), GoVersion: runtime.Version(), GOOS: runtime.GOOS, GOARCH: runtime.GOARCH,
		NumCPU: runtime.NumCPU(), GOMAXPROCS: runtime.GOMAXPROCS(0), Kernel: sh("uname", "-sr"), Commit: sh("git", "rev-parse", "--short", "HEAD"),
		Dirty: sh("git", "status", "--porcelain") != "", Brokers: brokers, LoadAtStart: loadavg(),
		Topology:   fmt.Sprintf("%d broker processes and the load generator on one host, loopback TCP, fsync before every acknowledgement", brokers),
		SharedHost: "numbers are from a small shared machine and are indicative only; compare runs by their recorded load averages"}
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, l := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(l, "model name") {
				e.CPUModel = strings.TrimSpace(l[strings.Index(l, ":")+1:])
				break
			}
		}
	}
	if b, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, l := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(l, "MemTotal:") {
				f := strings.Fields(l)
				kb, _ := strconv.Atoi(f[1])
				e.MemTotalMB = kb / 1024
			}
		}
	}
	e.DataDirFS = sh("sh", "-c", "df -T "+os.TempDir()+" | tail -1 | awk '{print $2}'")
	return e
}

func pct(sorted []time.Duration, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p)
	return float64(sorted[i].Microseconds()) / 1000
}

func latencyMetrics(m map[string]float64, prefix string, d []time.Duration) {
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	m[prefix+"_p50_ms"], m[prefix+"_p90_ms"], m[prefix+"_p99_ms"], m[prefix+"_max_ms"] = pct(d, .5), pct(d, .9), pct(d, .99), pct(d, 1)
	var sum time.Duration
	for _, x := range d {
		sum += x
	}
	if len(d) > 0 {
		m[prefix+"_mean_ms"] = float64(sum.Microseconds()) / 1000 / float64(len(d))
	}
	m[prefix+"_samples"] = float64(len(d))
}

type runner struct {
	cl      *client.Client
	cluster *proctest.Cluster
	report  *Report
	quick   bool
}

func (r *runner) topic(name string, parts, rf int32) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for {
		err := r.cl.CreateTopic(ctx, name, client.TopicConfig{Partitions: parts, ReplicationFactor: rf})
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	// wait for every partition to have a leader
	for p := int32(0); p < parts; p++ {
		for {
			l, _ := r.cluster.LeaderOf(ctx, r.cl, name, p)
			if l > 0 {
				break
			}
			if ctx.Err() != nil {
				fatal(ctx.Err())
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "sfbench:", err)
	os.Exit(1)
}

func (r *runner) record(res Result) {
	res.LoadAfter = loadavg()
	r.report.Results = append(r.report.Results, res)
	b, _ := json.Marshal(res.Metrics)
	fmt.Printf("%-34s %s\n", res.Scenario, b)
}

// produceThroughput sends n messages of size bytes with the given producers
// and acks level and records messages per second, MB per second and the latency
// from Send to acknowledgement.
func (r *runner) produceThroughput(name, topic string, n, size, producers int, acks client.Acks, idem bool) {
	before := loadavg()
	val := make([]byte, size)
	for i := range val {
		val[i] = byte('a' + i%26)
	}
	var lat [][]time.Duration
	var mu sync.Mutex
	var acked, failed atomic.Int64
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var wg sync.WaitGroup
	start := time.Now()
	for g := 0; g < producers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			cfg := client.ProducerConfig{Block: true, Idempotent: idem, BufferBytes: 32 << 20}
			cfg.SetAcks(acks)
			p := r.cl.NewProducer(cfg)
			local := make([]time.Duration, 0, n/producers)
			var lmu sync.Mutex
			per := n / producers
			for i := 0; i < per; i++ {
				t0 := time.Now()
				err := p.Send(ctx, client.Message{Topic: topic, Key: []byte(strconv.Itoa(g*per + i)), Value: val}, func(_ client.Result, err error) {
					if err != nil {
						failed.Add(1)
						return
					}
					acked.Add(1)
					lmu.Lock()
					local = append(local, time.Since(t0))
					lmu.Unlock()
				})
				if err != nil {
					fatal(err)
				}
			}
			if err := p.Close(ctx); err != nil {
				fatal(err)
			}
			mu.Lock()
			lat = append(lat, local)
			mu.Unlock()
		}(g)
	}
	wg.Wait()
	el := time.Since(start)
	var all []time.Duration
	for _, l := range lat {
		all = append(all, l...)
	}
	m := map[string]float64{"messages": float64(acked.Load()), "failed": float64(failed.Load()), "seconds": el.Seconds(),
		"msgs_per_sec": float64(acked.Load()) / el.Seconds(), "mb_per_sec": float64(acked.Load()) * float64(size) / 1e6 / el.Seconds()}
	latencyMetrics(m, "ack_latency", all)
	r.record(Result{Scenario: name, Params: map[string]any{"topic": topic, "messages": n, "value_bytes": size, "producers": producers, "acks": int(acks), "idempotent": idem},
		Metrics: m, LoadBefore: before, Notes: "ack latency is Send to acknowledgement and includes batching (linger 5 ms) and queueing behind a full buffer"})
}

func (r *runner) consumeThroughput(name, topic string, parts int, total int) {
	before := loadavg()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var got, bytes atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for p := 0; p < parts; p++ {
		end, err := r.cl.ListOffset(ctx, topic, int32(p), client.Latest)
		if err != nil {
			fatal(err)
		}
		wg.Add(1)
		go func(p int, end int64) {
			defer wg.Done()
			k, err := r.cl.NewConsumer(ctx, client.ConsumerConfig{ClientID: "bench", MaxPollRecords: 2000, FetchMaxBytes: 4 << 20, BufferBytes: 32 << 20})
			if err != nil {
				fatal(err)
			}
			defer k.Close(ctx)
			if err := k.Assign(ctx, client.TP{Topic: topic, Partition: int32(p)}); err != nil {
				fatal(err)
			}
			var next int64
			for next < end {
				recs, err := k.Poll(ctx)
				if err != nil {
					fatal(err)
				}
				for _, rec := range recs {
					next = rec.Offset + 1
					bytes.Add(int64(len(rec.Value) + len(rec.Key)))
				}
				got.Add(int64(len(recs)))
			}
		}(p, end)
	}
	wg.Wait()
	el := time.Since(start)
	m := map[string]float64{"messages": float64(got.Load()), "seconds": el.Seconds(), "msgs_per_sec": float64(got.Load()) / el.Seconds(),
		"mb_per_sec": float64(bytes.Load()) / 1e6 / el.Seconds()}
	r.record(Result{Scenario: name, Params: map[string]any{"topic": topic, "partitions": parts, "one_consumer_per_partition": true}, Metrics: m, LoadBefore: before,
		Notes: "reads a preloaded topic from offset 0; includes the first fetch round trips"})
}

// commitLatency measures SendSync one message at a time: the time for a record
// to be appended on the leader, replicated to a majority, fsynced and applied.
func (r *runner) commitLatency(name, topic string, n, size int, acks client.Acks) {
	before := loadavg()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cfg := client.ProducerConfig{Linger: time.Millisecond}
	cfg.SetAcks(acks)
	p := r.cl.NewProducer(cfg)
	defer p.Close(ctx)
	val := make([]byte, size)
	for i := 0; i < 50; i++ { // warm up connections and metadata
		p.SendSync(ctx, client.Message{Topic: topic, Manual: true, Partition: 0, Value: val})
	}
	d := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		t0 := time.Now()
		if _, err := p.SendSync(ctx, client.Message{Topic: topic, Manual: true, Partition: 0, Value: val}); err != nil {
			fatal(err)
		}
		d = append(d, time.Since(t0))
	}
	m := map[string]float64{}
	latencyMetrics(m, "commit", d)
	r.record(Result{Scenario: name, Params: map[string]any{"topic": topic, "messages": n, "value_bytes": size, "acks": int(acks), "in_flight": 1}, Metrics: m, LoadBefore: before})
}

// endToEnd measures the time from Send to the consumer receiving the record,
// one message every few milliseconds.
func (r *runner) endToEnd(name, topic string, n int) {
	before := loadavg()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	k, err := r.cl.NewConsumer(ctx, client.ConsumerConfig{ClientID: "e2e", StartFrom: client.Latest, FetchMaxWait: 50 * time.Millisecond})
	if err != nil {
		fatal(err)
	}
	defer k.Close(ctx)
	if err := k.Assign(ctx, client.TP{Topic: topic, Partition: 0}); err != nil {
		fatal(err)
	}
	p := r.cl.NewProducer(client.ProducerConfig{Linger: time.Millisecond})
	defer p.Close(ctx)
	var lat []time.Duration
	done := make(chan struct{})
	go func() {
		defer close(done)
		for len(lat) < n {
			recs, err := k.Poll(ctx)
			if err != nil {
				return
			}
			now := time.Now().UnixNano()
			for _, rec := range recs {
				if len(rec.Value) >= 8 {
					lat = append(lat, time.Duration(now-int64(binary.BigEndian.Uint64(rec.Value))))
				}
			}
		}
	}()
	time.Sleep(300 * time.Millisecond)
	for i := 0; i < n; i++ {
		v := make([]byte, 64)
		binary.BigEndian.PutUint64(v, uint64(time.Now().UnixNano()))
		if err := p.Send(ctx, client.Message{Topic: topic, Manual: true, Partition: 0, Value: v}, nil); err != nil {
			fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	select {
	case <-done:
	case <-time.After(20 * time.Second):
	}
	m := map[string]float64{}
	latencyMetrics(m, "end_to_end", lat)
	r.record(Result{Scenario: name, Params: map[string]any{"topic": topic, "messages": n, "interval_ms": 5, "fetch_max_wait_ms": 50}, Metrics: m, LoadBefore: before})
}

// failover kills the leader of a partition with SIGKILL while a producer writes
// to it one message at a time, and measures the gap in acknowledged writes.
func (r *runner) failover(name, topic string) {
	before := loadavg()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	lead, err := r.cluster.LeaderOf(ctx, r.cl, topic, 0)
	if err != nil || lead == 0 {
		fatal(fmt.Errorf("no leader: %v", err))
	}
	p := r.cl.NewProducer(client.ProducerConfig{Linger: time.Millisecond, Delivery: 60 * time.Second})
	defer p.Close(ctx)
	var mu sync.Mutex
	var acks []time.Time
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := p.SendSync(ctx, client.Message{Topic: topic, Manual: true, Partition: 0, Value: []byte("x")}); err == nil {
				mu.Lock()
				acks = append(acks, time.Now())
				mu.Unlock()
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	time.Sleep(1500 * time.Millisecond)
	killAt := time.Now()
	if err := r.cluster.Kill(lead); err != nil {
		fatal(err)
	}
	time.Sleep(6 * time.Second)
	close(stop)
	wg.Wait()
	mu.Lock()
	var lastBefore, firstAfter time.Time
	var maxGap time.Duration
	for i, a := range acks {
		if a.Before(killAt) {
			lastBefore = a
		} else if firstAfter.IsZero() {
			firstAfter = a
		}
		if i > 0 && a.Sub(acks[i-1]) > maxGap {
			maxGap = a.Sub(acks[i-1])
		}
	}
	mu.Unlock()
	m := map[string]float64{"kill_to_first_ack_after_ms": float64(firstAfter.Sub(killAt).Microseconds()) / 1000,
		"last_ack_before_to_first_ack_after_ms": float64(firstAfter.Sub(lastBefore).Microseconds()) / 1000, "max_ack_gap_ms": float64(maxGap.Microseconds()) / 1000,
		"acks_total": float64(len(acks))}
	t0 := time.Now()
	if err := r.cluster.Restart(lead); err != nil {
		fatal(err)
	}
	rctx, rc := context.WithTimeout(ctx, 60*time.Second)
	defer rc()
	if err := r.cluster.WaitReady(rctx); err != nil {
		fatal(err)
	}
	m["restart_to_ready_ms"] = float64(time.Since(t0).Microseconds()) / 1000
	r.record(Result{Scenario: name, Params: map[string]any{"topic": topic, "killed_broker": lead, "signal": "SIGKILL", "writer": "one synchronous producer, acks=all, 2 ms pause between sends"},
		Metrics: m, LoadBefore: before, Notes: "gap of acknowledged writes seen by one producer after the leader of the partition was killed, and the restart time of the killed broker"})
}

// restartWithData kills every broker, restarts them over the data written so
// far and measures time to ready and to the first successful fetch.
func (r *runner) restartWithData(name, topic string) {
	before := loadavg()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var bytes int64
	for _, b := range r.cluster.Brokers {
		out := sh("du", "-sb", b.DataDir)
		f := strings.Fields(out)
		if len(f) > 0 {
			n, _ := strconv.ParseInt(f[0], 10, 64)
			bytes += n
		}
	}
	for _, b := range r.cluster.Brokers {
		if b.Alive() {
			if err := r.cluster.Kill(b.ID); err != nil {
				fatal(err)
			}
		}
	}
	t0 := time.Now()
	for _, b := range r.cluster.Brokers {
		if err := r.cluster.Restart(b.ID); err != nil {
			fatal(err)
		}
	}
	if err := r.cluster.WaitReady(ctx); err != nil {
		fatal(err)
	}
	ready := time.Since(t0)
	// first fetch
	k, _ := r.cl.NewConsumer(ctx, client.ConsumerConfig{ClientID: "recovery"})
	defer k.Close(ctx)
	for {
		if err := k.Assign(ctx, client.TP{Topic: topic, Partition: 0}); err == nil {
			rctx, rc := context.WithTimeout(ctx, 2*time.Second)
			recs, err := k.Poll(rctx)
			rc()
			if err == nil && len(recs) > 0 {
				break
			}
		}
		if ctx.Err() != nil {
			fatal(ctx.Err())
		}
		time.Sleep(50 * time.Millisecond)
	}
	m := map[string]float64{"all_brokers_ready_ms": float64(ready.Microseconds()) / 1000, "first_fetch_ms": float64(time.Since(t0).Microseconds()) / 1000,
		"data_dir_bytes_total": float64(bytes)}
	r.record(Result{Scenario: name, Params: map[string]any{"signal": "SIGKILL to all brokers", "topic": topic}, Metrics: m, LoadBefore: before,
		Notes: "data_dir_bytes_total is the size of all three brokers' data directories (replicas, Raft logs and snapshots)"})
}

func main() {
	out := flag.String("out", "", "write the JSON report here")
	quick := flag.Bool("quick", false, "small workload for a smoke run")
	msgs := flag.Int("messages", 200000, "messages per throughput scenario")
	flag.Parse()
	bin, err := proctest.Binary(false)
	if err != nil {
		fatal(err)
	}
	const nb = 3
	c, err := proctest.Start(bin, nb)
	if err != nil {
		fatal(err)
	}
	defer c.Close()
	cl, err := c.Client()
	if err != nil {
		fatal(err)
	}
	defer cl.Close()
	rep := &Report{Env: environment(nb)}
	r := &runner{cl: cl, cluster: c, report: rep, quick: *quick}
	n, lat := *msgs, 3000
	if *quick {
		n, lat = 5000, 200
	}
	r.topic("t-rf3", 3, 3)
	r.topic("t-rf1", 3, 1)
	r.topic("lat-rf3", 1, 3)
	r.topic("lat-rf1", 1, 1)
	r.topic("e2e", 1, 3)
	r.topic("fail", 1, 3)
	r.produceThroughput("produce rf3 acks=all 1KiB x1", "t-rf3", n, 1024, 1, client.AcksAll, false)
	r.produceThroughput("produce rf3 acks=all 1KiB x4", "t-rf3", n, 1024, 4, client.AcksAll, false)
	r.produceThroughput("produce rf3 acks=all 100B x4", "t-rf3", n, 100, 4, client.AcksAll, false)
	r.produceThroughput("produce rf3 acks=all idem 1KiB x4", "t-rf3", n, 1024, 4, client.AcksAll, true)
	r.produceThroughput("produce rf1 acks=all 1KiB x4", "t-rf1", n, 1024, 4, client.AcksAll, false)
	r.consumeThroughput("consume rf3 3 partitions", "t-rf3", 3, 0)
	r.commitLatency("commit latency rf3 acks=all 1KiB", "lat-rf3", lat, 1024, client.AcksAll)
	r.commitLatency("commit latency rf1 acks=all 1KiB", "lat-rf1", lat, 1024, client.AcksAll)
	r.endToEnd("end to end latency rf3", "e2e", lat/2)
	r.failover("leader SIGKILL failover", "fail")
	r.restartWithData("restart all brokers after SIGKILL", "t-rf3")
	rep.Env.LoadAtStart = rep.Env.LoadAtStart + " (at start); " + loadavg() + " (at end)"
	if *out != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			fatal(err)
		}
		fmt.Println("wrote", *out)
	}
}
