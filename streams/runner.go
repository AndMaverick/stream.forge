package streams

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"streamforge/client"
	"streamforge/internal/cluster"
)

// ErrLate is returned by a Processor for an event rejected as too late. The
// runner sends it to the dead letter topic (when configured) and counts it; the
// event time still counts for the watermark.
var ErrLate = errors.New("streams: event is later than the allowed lateness")

// Emitter hands results to the runner's producer. Emit waits while the
// producer's buffer is full (backpressure) and returns early only when the
// runner is stopping.
type Emitter interface {
	Emit(m client.Message) error
}

// Processor is the user logic of a job. The runner calls it from one goroutine.
type Processor interface {
	// Process handles one record and returns its event time (NoTime when it has
	// none). A returned error sends the record to the dead letter topic, or ends
	// the run when none is configured; ErrLate is counted separately.
	Process(rec client.Record, out Emitter) (eventTime int64, err error)
	// Advance is called when the watermark moved forward.
	Advance(watermark int64, out Emitter) error
	// Snapshot and Restore carry the state through checkpoints.
	Snapshot() ([]byte, error)
	Restore([]byte) error
}

// Config configures a Runner.
type Config struct {
	Client *client.Client
	// Job names the job: it is the consumer group that offsets are committed to
	// and the key of the job's checkpoint. One instance per job may run.
	Job    string
	Topics []string

	// CheckpointTopic is a compacted single partition topic, created when it does
	// not exist. Default "__streams_checkpoints".
	CheckpointTopic string
	// CheckpointReplication is the replication factor used when the checkpoint
	// topic is created. Default 1; use the cluster's factor in production.
	CheckpointReplication int32
	CheckpointEvery       int           // records between checkpoints, default 1000
	CheckpointInterval    time.Duration // maximum time between checkpoints of a busy job, default 5s

	DeadLetterTopic string // optional; failed and late records are copied here with headers

	OutOfOrderness time.Duration // watermark bound
	IdleAfter      time.Duration // exclude a partition silent this long from the watermark (0: never)

	// Replay ignores the stored checkpoint and starts from the earliest offsets
	// with empty processor state. The next checkpoint overwrites the old one.
	Replay bool

	ProducerBufferBytes int64 // bound on unsent output, default 1 MiB
	PollWait            time.Duration
	// Now is the wall clock; tests replace it.
	Now func() time.Time
}

func (c *Config) defaults() {
	if c.CheckpointTopic == "" {
		c.CheckpointTopic = "__streams_checkpoints"
	}
	if c.CheckpointReplication <= 0 {
		c.CheckpointReplication = 1
	}
	if c.CheckpointEvery <= 0 {
		c.CheckpointEvery = 1000
	}
	if c.CheckpointInterval <= 0 {
		c.CheckpointInterval = 5 * time.Second
	}
	if c.ProducerBufferBytes <= 0 {
		c.ProducerBufferBytes = 1 << 20
	}
	if c.PollWait <= 0 {
		c.PollWait = 200 * time.Millisecond
	}
	if c.Now == nil {
		c.Now = time.Now
	}
}

// Stats are counters of a run.
type Stats struct {
	Processed          int64
	Emitted            int64
	DeadLettered       int64
	Late               int64
	Checkpoints        int64
	BackpressureWaits  int64 // times Emit found the producer buffer full
	Restored           bool  // the run started from a checkpoint
	LastCheckpointSeq  int64
	LastWatermark      int64
	CheckpointDuration time.Duration // of the most recent checkpoint
}

// Runner executes a Processor over the source topics.
type Runner struct {
	cfg  Config
	proc Processor

	tracker *WatermarkTracker
	prod    *client.Producer
	cons    *client.Consumer
	ctx     context.Context

	sendErr atomic.Pointer[error]

	done map[client.TP]int64 // next offset to read per partition: everything before it was processed

	mu    sync.Mutex
	stats Stats
	seq   int64
}

// NewRunner creates a runner.
func NewRunner(cfg Config, proc Processor) (*Runner, error) {
	cfg.defaults()
	if cfg.Client == nil || cfg.Job == "" || len(cfg.Topics) == 0 || proc == nil {
		return nil, errors.New("streams: a client, a job name, source topics and a processor are required")
	}
	return &Runner{cfg: cfg, proc: proc, tracker: NewWatermarkTracker(cfg.OutOfOrderness, cfg.IdleAfter), done: map[client.TP]int64{}}, nil
}

// Stats returns a copy of the counters.
func (r *Runner) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

func (r *Runner) update(f func(*Stats)) {
	r.mu.Lock()
	f(&r.stats)
	r.mu.Unlock()
}

type checkpoint struct {
	Job     string           `json:"job"`
	Seq     int64            `json:"seq"`
	Offsets map[string]int64 `json:"offsets"`
	Tracker TrackerState     `json:"tracker"`
	State   []byte           `json:"state"`
}

// Emit implements Emitter.
func (r *Runner) Emit(m client.Message) error {
	for {
		if e := r.sendErr.Load(); e != nil {
			return *e
		}
		err := r.prod.Send(r.ctx, m, func(_ client.Result, err error) {
			if err != nil {
				r.sendErr.CompareAndSwap(nil, &err)
			}
		})
		switch {
		case err == nil:
			r.update(func(s *Stats) { s.Emitted++ })
			return nil
		case errors.Is(err, client.ErrBufferFull):
			r.update(func(s *Stats) { s.BackpressureWaits++ })
			select {
			case <-r.ctx.Done():
				return r.ctx.Err()
			case <-time.After(time.Millisecond):
			}
		default:
			return err
		}
	}
}

func parseTP(s string) (client.TP, bool) {
	i := strings.LastIndex(s, "/")
	if i < 0 {
		return client.TP{}, false
	}
	p, err := strconv.ParseInt(s[i+1:], 10, 32)
	if err != nil {
		return client.TP{}, false
	}
	return client.TP{Topic: s[:i], Partition: int32(p)}, true
}

// Run executes the job until ctx is cancelled, then writes a final checkpoint
// and returns nil. A processing or delivery error ends the run with that error
// and writes no checkpoint: the last good one stays authoritative, and a new
// run resumes from it.
func (r *Runner) Run(ctx context.Context) (err error) {
	r.ctx = ctx
	cl := r.cfg.Client
	if err := r.ensureCheckpointTopic(ctx); err != nil {
		return err
	}
	r.prod = cl.NewProducer(client.ProducerConfig{Idempotent: true, BufferBytes: r.cfg.ProducerBufferBytes, Linger: 2 * time.Millisecond, Delivery: 60 * time.Second, ClientID: "streams-" + r.cfg.Job})
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if cerr := r.prod.Close(cctx); cerr != nil && err == nil {
			err = cerr
		}
	}()
	k, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: r.cfg.Job, ClientID: "streams-" + r.cfg.Job})
	if err != nil {
		return err
	}
	r.cons = k
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		k.Close(cctx)
	}()

	var tps []client.TP
	for _, t := range r.cfg.Topics {
		n, err := cl.PartitionCount(ctx, t)
		if err != nil {
			return fmt.Errorf("streams: source topic %s: %w", t, err)
		}
		for p := 0; p < n; p++ {
			tps = append(tps, client.TP{Topic: t, Partition: int32(p)})
		}
	}
	if err := k.Assign(ctx, tps...); err != nil {
		return err
	}
	now := r.cfg.Now()
	for _, tp := range tps {
		r.tracker.Register(tp, now)
	}
	if r.cfg.Replay {
		for _, tp := range tps {
			off, err := cl.ListOffset(ctx, tp.Topic, tp.Partition, client.Earliest)
			if err != nil {
				return err
			}
			if err := k.Seek(tp, off); err != nil {
				return err
			}
		}
	} else if err := r.restore(ctx, k, tps); err != nil {
		return err
	}

	for _, tp := range tps {
		if pos, ok := k.Position(tp); ok {
			r.done[tp] = pos
		}
	}
	sinceCP, lastCP := 0, r.cfg.Now()
	lastWM := r.Stats().LastWatermark
	if !r.Stats().Restored {
		lastWM = NoTime
	}
	for {
		if ctx.Err() != nil {
			return r.finish()
		}
		if e := r.sendErr.Load(); e != nil {
			return fmt.Errorf("streams: output delivery failed: %w", *e)
		}
		pctx, cancel := context.WithTimeout(ctx, r.cfg.PollWait)
		recs, perr := k.Poll(pctx)
		cancel()
		if perr != nil && !errors.Is(perr, context.DeadlineExceeded) && !errors.Is(perr, context.Canceled) {
			return perr
		}
		for _, rec := range recs {
			if err := r.handle(rec); err != nil {
				return err
			}
			r.done[client.TP{Topic: rec.Topic, Partition: rec.Partition}] = rec.Offset + 1
			sinceCP++
			// The watermark is advanced after every record, so that lateness is
			// decided per record and not per fetched batch.
			if wm := r.tracker.Current(r.cfg.Now()); wm != NoTime && wm > lastWM {
				if err := r.proc.Advance(wm, r); err != nil {
					return err
				}
				lastWM = wm
				r.update(func(s *Stats) { s.LastWatermark = wm })
			}
			if sinceCP >= r.cfg.CheckpointEvery {
				if err := r.checkpoint(ctx); err != nil {
					if ctx.Err() != nil {
						return nil
					}
					return err
				}
				sinceCP, lastCP = 0, r.cfg.Now()
			}
		}
		now := r.cfg.Now()
		if wm := r.tracker.Current(now); wm != NoTime && wm > lastWM { // idle partitions can release the watermark
			if err := r.proc.Advance(wm, r); err != nil {
				return err
			}
			lastWM = wm
			r.update(func(s *Stats) { s.LastWatermark = wm })
		}
		if sinceCP > 0 && now.Sub(lastCP) >= r.cfg.CheckpointInterval {
			if err := r.checkpoint(ctx); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			sinceCP, lastCP = 0, r.cfg.Now()
		}
	}
}

// finish writes the final checkpoint on a clean stop.
func (r *Runner) finish() error {
	cctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r.ctx = cctx
	if e := r.sendErr.Load(); e != nil {
		return fmt.Errorf("streams: output delivery failed: %w", *e)
	}
	return r.checkpoint(cctx)
}

func (r *Runner) handle(rec client.Record) error {
	ts, err := r.proc.Process(rec, r)
	r.update(func(s *Stats) { s.Processed++ })
	if err == nil || errors.Is(err, ErrLate) {
		r.tracker.Observe(client.TP{Topic: rec.Topic, Partition: rec.Partition}, ts, r.cfg.Now())
	}
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrLate) {
		r.update(func(s *Stats) { s.Late++ })
	}
	if r.cfg.DeadLetterTopic == "" {
		if errors.Is(err, ErrLate) {
			return nil // dropped and counted
		}
		return fmt.Errorf("streams: %s/%d offset %d: %w", rec.Topic, rec.Partition, rec.Offset, err)
	}
	hdrs := append([]client.Header(nil), rec.Headers...)
	hdrs = append(hdrs, client.Header{Key: "sf-error", Value: []byte(err.Error())},
		client.Header{Key: "sf-source", Value: []byte(fmt.Sprintf("%s/%d/%d", rec.Topic, rec.Partition, rec.Offset))})
	r.update(func(s *Stats) { s.DeadLettered++ })
	return r.Emit(client.Message{Topic: r.cfg.DeadLetterTopic, Key: rec.Key, Value: rec.Value, Headers: hdrs, Timestamp: time.UnixMilli(rec.Timestamp)})
}

func (r *Runner) ensureCheckpointTopic(ctx context.Context) error {
	err := r.cfg.Client.CreateTopic(ctx, r.cfg.CheckpointTopic, client.TopicConfig{Partitions: 1, ReplicationFactor: r.cfg.CheckpointReplication, Compact: true})
	if err != nil && !errors.Is(err, cluster.ErrTopicExists) {
		return fmt.Errorf("streams: creating checkpoint topic: %w", err)
	}
	return nil
}

// restore loads the newest checkpoint of the job and seeks to its offsets.
func (r *Runner) restore(ctx context.Context, k *client.Consumer, tps []client.TP) error {
	cl := r.cfg.Client
	cp := client.TP{Topic: r.cfg.CheckpointTopic, Partition: 0}
	end, err := cl.ListOffset(ctx, cp.Topic, 0, client.Latest)
	if err != nil {
		return err
	}
	rc, err := cl.NewConsumer(ctx, client.ConsumerConfig{ClientID: "streams-restore"})
	if err != nil {
		return err
	}
	defer rc.Close(ctx)
	if err := rc.Assign(ctx, cp); err != nil {
		return err
	}
	var latest *checkpoint
	for pos := int64(0); pos < end; {
		recs, err := rc.Poll(ctx)
		if err != nil {
			return err
		}
		for _, rec := range recs {
			pos = rec.Offset + 1
			if string(rec.Key) != r.cfg.Job || rec.Value == nil {
				continue
			}
			var c checkpoint
			if err := json.Unmarshal(rec.Value, &c); err != nil {
				return fmt.Errorf("streams: checkpoint record at offset %d is corrupt: %w", rec.Offset, err)
			}
			latest = &c
		}
	}
	if latest == nil {
		return nil
	}
	if err := r.proc.Restore(latest.State); err != nil {
		return err
	}
	r.tracker.Restore(latest.Tracker, r.cfg.Now())
	for _, tp := range tps {
		r.tracker.Register(tp, r.cfg.Now())
	}
	for _, tp := range tps {
		if off, ok := latest.Offsets[tp.String()]; ok {
			if err := k.Seek(tp, off); err != nil {
				return err
			}
		}
	}
	r.mu.Lock()
	r.seq = latest.Seq
	r.stats.Restored = true
	r.stats.LastCheckpointSeq = latest.Seq
	r.stats.LastWatermark = latest.Tracker.WM
	r.mu.Unlock()
	return nil
}

// checkpoint makes all output durable, then records state and positions.
func (r *Runner) checkpoint(ctx context.Context) error {
	t0 := time.Now()
	if err := r.prod.Flush(ctx); err != nil {
		return err
	}
	if e := r.sendErr.Load(); e != nil {
		return fmt.Errorf("streams: output delivery failed: %w", *e)
	}
	state, err := r.proc.Snapshot()
	if err != nil {
		return err
	}
	offs := map[string]int64{}
	for tp, next := range r.done {
		offs[tp.String()] = next
	}
	r.mu.Lock()
	r.seq++
	seq := r.seq
	r.mu.Unlock()
	b, err := json.Marshal(checkpoint{Job: r.cfg.Job, Seq: seq, Offsets: offs, Tracker: r.tracker.State(), State: state})
	if err != nil {
		return err
	}
	if _, err := r.prod.SendSync(ctx, client.Message{Topic: r.cfg.CheckpointTopic, Manual: true, Partition: 0, Key: []byte(r.cfg.Job), Value: b}); err != nil {
		return fmt.Errorf("streams: writing checkpoint: %w", err)
	}
	commit := map[client.TP]int64{}
	for tp, next := range r.done {
		commit[tp] = next
	}
	if err := r.cons.CommitOffsets(ctx, commit); err != nil && !errors.Is(err, client.ErrRebalanced) {
		return err
	}
	r.update(func(s *Stats) {
		s.Checkpoints++
		s.LastCheckpointSeq = seq
		s.CheckpointDuration = time.Since(t0)
	})
	return nil
}

// WindowedJob adapts a Windower to a Processor.
type WindowedJob[K comparable, V, A any] struct {
	Windower *Windower[K, V, A]
	// Decode extracts key, value and event time (Unix ms) from a record.
	Decode func(rec client.Record) (K, V, int64, error)
	// Encode turns a window result into the message to produce.
	Encode func(Output[K, A]) (client.Message, error)
}

// Process implements Processor.
func (j *WindowedJob[K, V, A]) Process(rec client.Record, _ Emitter) (int64, error) {
	k, v, ts, err := j.Decode(rec)
	if err != nil {
		return NoTime, err
	}
	if !j.Windower.Add(k, v, ts) {
		return ts, ErrLate
	}
	return ts, nil
}

// Advance implements Processor.
func (j *WindowedJob[K, V, A]) Advance(wm int64, out Emitter) error {
	for _, o := range j.Windower.Advance(wm) {
		m, err := j.Encode(o)
		if err != nil {
			return err
		}
		if err := out.Emit(m); err != nil {
			return err
		}
	}
	return nil
}

// Snapshot implements Processor.
func (j *WindowedJob[K, V, A]) Snapshot() ([]byte, error) { return j.Windower.Snapshot() }

// Restore implements Processor.
func (j *WindowedJob[K, V, A]) Restore(b []byte) error { return j.Windower.Restore(b) }
