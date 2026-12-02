package client

import (
	"context"
	"errors"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"streamforge/internal/cluster"
	"streamforge/internal/record"
	"streamforge/internal/wire"
)

// Codec is a batch compression codec.
type Codec = record.Codec

// Compression codecs.
const (
	CompressNone  = record.None
	CompressFlate = record.Flate
	CompressGzip  = record.Gzip
)

// Header is a record header.
type Header = record.KV

// Message is a record to produce.
type Message struct {
	Topic     string
	Partition int32 // used only when Manual is true
	Manual    bool  // send to Partition instead of choosing one by key
	Key       []byte
	Value     []byte // nil is a tombstone
	Headers   []Header
	Timestamp time.Time // zero means the time of the Send call
}

// Result reports the outcome of one produced message.
type Result struct {
	Topic     string
	Partition int32
	// Offset is the assigned offset, or -1 when the level of acknowledgement
	// does not report one (AcksNone, AcksLeader).
	Offset int64
	// Duplicate is true when the broker recognised the batch as a retry of one it
	// already stored (idempotent producers only).
	Duplicate bool
}

// ProducerConfig configures a Producer. Zero values select the defaults noted.
type ProducerConfig struct {
	Acks         Acks // default AcksAll; use SetAcks to choose another
	acksSet      bool
	Idempotent   bool          // attach a producer id and sequence numbers so that retries do not duplicate
	Linger       time.Duration // default 5ms: how long a batch waits for more records
	BatchBytes   int           // default 256 KiB
	BatchRecords int           // default 1000
	// MaxMessageBytes rejects larger messages at Send, so one oversized record
	// cannot fail the batch it would share. Default 1 MiB.
	MaxMessageBytes int
	Compression     Codec
	BufferBytes     int64         // default 32 MiB of unsent records
	Block           bool          // wait for buffer space instead of returning ErrBufferFull
	Delivery        time.Duration // default 30s: time allowed to deliver a batch, retries included
	Partitioner     func(key []byte, partitions int) int
	ClientID        string
}

// SetAcks selects the acknowledgement level explicitly (AcksNone is the zero
// value of Acks, so it cannot be told apart from "unset" otherwise).
func (c *ProducerConfig) SetAcks(a Acks) { c.Acks, c.acksSet = a, true }

func (c *ProducerConfig) defaults() {
	if !c.acksSet && c.Acks == 0 {
		c.Acks = AcksAll
	}
	if c.Linger <= 0 {
		c.Linger = 5 * time.Millisecond
	}
	if c.BatchBytes <= 0 {
		c.BatchBytes = 256 << 10
	}
	if c.MaxMessageBytes <= 0 {
		c.MaxMessageBytes = 1 << 20
	}
	if c.BatchRecords <= 0 {
		c.BatchRecords = 1000
	}
	if c.BufferBytes <= 0 {
		c.BufferBytes = 32 << 20
	}
	if c.Delivery <= 0 {
		c.Delivery = 30 * time.Second
	}
	if c.Partitioner == nil {
		c.Partitioner = HashPartitioner
	}
	if c.ClientID == "" {
		c.ClientID = "streamforge-producer"
	}
}

// HashPartitioner maps a key to a partition with FNV-1a. A nil key returns -1,
// which tells the producer to spread such records itself.
func HashPartitioner(key []byte, partitions int) int {
	if key == nil {
		return -1
	}
	h := fnv.New32a()
	h.Write(key)
	return int(h.Sum32() % uint32(partitions))
}

type item struct {
	rec  record.Record
	size int64
	cb   func(Result, error)
	at   time.Time
}

// Producer batches messages per partition and delivers them in order, one batch
// in flight per partition.
type Producer struct {
	c   *Client
	cfg ProducerConfig

	mu      sync.Mutex
	workers map[cluster.TP]*worker
	used    int64
	space   chan struct{} // closed and replaced whenever buffer space is released
	rr      map[string]*stickyRR
	closed  bool
	pid     int64
	pidMu   sync.Mutex // serialises producer id allocation
	pidGen  int        // incremented when the producer id is replaced
	seqs    map[cluster.TP]int32
	flushN  atomic.Int64
	idle    chan struct{} // closed and replaced whenever the outstanding count reaches zero
	out     int64         // messages accepted and not yet completed
	wg      sync.WaitGroup
	stop    chan struct{}
}

type stickyRR struct{ part, n int }

// NewProducer creates a producer on a client.
func (c *Client) NewProducer(cfg ProducerConfig) *Producer {
	cfg.defaults()
	return &Producer{c: c, cfg: cfg, workers: map[cluster.TP]*worker{}, space: make(chan struct{}), idle: make(chan struct{}),
		rr: map[string]*stickyRR{}, seqs: map[cluster.TP]int32{}, stop: make(chan struct{})}
}

// Send queues a message. The callback runs once, on another goroutine, with the
// result or the error that ended delivery. Send returns an error only when the
// message was not accepted (closed producer, buffer full, invalid message,
// cancelled context); the callback is then not called.
func (p *Producer) Send(ctx context.Context, m Message, cb func(Result, error)) error {
	if !cluster.ValidTopicName(m.Topic) {
		return &Error{Code: cluster.ErrInvalidRequest, Op: "send: topic name"}
	}
	var ts int64
	if m.Timestamp.IsZero() {
		ts = time.Now().UnixMilli()
	} else {
		ts = m.Timestamp.UnixMilli()
	}
	size := int64(len(m.Key) + len(m.Value) + 24)
	for _, h := range m.Headers {
		size += int64(len(h.Key) + len(h.Value) + 8)
	}
	if size > int64(p.cfg.MaxMessageBytes) {
		return &Error{Code: cluster.ErrMessageTooLarge, Op: "send"}
	}
	var tp cluster.TP
	if m.Manual {
		tp = cluster.TP{Topic: m.Topic, Partition: m.Partition}
	} else {
		n, err := p.c.PartitionCount(ctx, m.Topic)
		if err != nil {
			return err
		}
		part := p.cfg.Partitioner(m.Key, n)
		if part < 0 {
			part = p.sticky(m.Topic, n)
		}
		tp = cluster.TP{Topic: m.Topic, Partition: int32(part % n)}
	}
	if err := p.acquire(ctx, size); err != nil {
		return err
	}
	it := &item{rec: record.Record{Timestamp: ts, Key: m.Key, Value: m.Value, Headers: m.Headers}, size: size, cb: cb, at: time.Now()}
	p.mu.Lock()
	if p.closed {
		p.used -= size
		p.mu.Unlock()
		return ErrClosed
	}
	w := p.workers[tp]
	if w == nil {
		w = &worker{p: p, tp: tp, wake: make(chan struct{}, 1)}
		p.workers[tp] = w
		p.wg.Add(1)
		go w.run()
	}
	p.out++
	p.mu.Unlock()
	w.add(it)
	return nil
}

// SendSync sends one message and waits for its result.
func (p *Producer) SendSync(ctx context.Context, m Message) (Result, error) {
	type out struct {
		r   Result
		err error
	}
	ch := make(chan out, 1)
	if err := p.Send(ctx, m, func(r Result, err error) { ch <- out{r, err} }); err != nil {
		return Result{}, err
	}
	select {
	case o := <-ch:
		return o.r, o.err
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}

func (p *Producer) sticky(topic string, n int) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.rr[topic]
	if s == nil {
		s = &stickyRR{}
		p.rr[topic] = s
	}
	s.n++
	if s.n > p.cfg.BatchRecords {
		s.n, s.part = 1, s.part+1
	}
	return s.part % n
}

func (p *Producer) acquire(ctx context.Context, n int64) error {
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return ErrClosed
		}
		if p.used == 0 || p.used+n <= p.cfg.BufferBytes {
			p.used += n
			p.mu.Unlock()
			return nil
		}
		ch := p.space
		p.mu.Unlock()
		if !p.cfg.Block {
			return ErrBufferFull
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-p.stop:
			return ErrClosed
		}
	}
}

// complete releases buffer space and wakes waiters.
func (p *Producer) complete(bytes int64, n int) {
	p.mu.Lock()
	p.used -= bytes
	p.out -= int64(n)
	close(p.space)
	p.space = make(chan struct{})
	if p.out == 0 {
		close(p.idle)
		p.idle = make(chan struct{})
	}
	p.mu.Unlock()
}

// Flush sends everything buffered without waiting for the linger time and
// returns when every accepted message has completed (delivered or failed).
func (p *Producer) Flush(ctx context.Context) error {
	p.flushN.Add(1)
	defer p.flushN.Add(-1)
	for {
		p.mu.Lock()
		if p.out == 0 {
			p.mu.Unlock()
			return nil
		}
		idle := p.idle
		ws := make([]*worker, 0, len(p.workers))
		for _, w := range p.workers {
			ws = append(ws, w)
		}
		p.mu.Unlock()
		for _, w := range ws {
			w.kick()
		}
		select {
		case <-idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Close flushes, stops the workers and fails anything still undelivered.
func (p *Producer) Close(ctx context.Context) error {
	err := p.Flush(ctx)
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return err
	}
	p.closed = true
	close(p.stop)
	p.mu.Unlock()
	p.wg.Wait()
	return err
}

// producerID returns the producer id, allocating one on first use.
func (p *Producer) producerID(ctx context.Context) (int64, int, error) {
	p.pidMu.Lock()
	defer p.pidMu.Unlock()
	if p.pid != 0 {
		return p.pid, p.pidGen, nil
	}
	var pid int64
	err := p.c.controllerCall(ctx, wire.APIAllocPID, nil, func(b []byte) (ErrCode, int32, error) {
		r, err := wire.DecodePIDResp(b)
		pid = r.ProducerID
		return r.Err, r.Controller, err
	}, "allocate producer id")
	if err != nil {
		return 0, 0, err
	}
	p.pid = pid
	p.pidGen++
	p.mu.Lock()
	p.seqs = map[cluster.TP]int32{}
	p.mu.Unlock()
	return pid, p.pidGen, nil
}

// resetPID discards the producer id seen at generation gen, so the next batch
// allocates a new one and starts its sequences from zero.
func (p *Producer) resetPID(gen int) {
	p.pidMu.Lock()
	if p.pidGen == gen {
		p.pid = 0
	}
	p.pidMu.Unlock()
}

type worker struct {
	p    *Producer
	tp   cluster.TP
	wake chan struct{}

	mu    sync.Mutex
	items []*item
	bytes int64
}

func (w *worker) add(it *item) {
	w.mu.Lock()
	w.items = append(w.items, it)
	w.bytes += it.size
	full := w.bytes >= int64(w.p.cfg.BatchBytes) || len(w.items) >= w.p.cfg.BatchRecords
	first := len(w.items) == 1
	w.mu.Unlock()
	if full || first {
		w.kick()
	}
}

func (w *worker) kick() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// take removes the next batch worth of items when it is ready to go.
func (w *worker) take(force bool) []*item {
	cfg := &w.p.cfg
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.items) == 0 {
		return nil
	}
	full := w.bytes >= int64(cfg.BatchBytes) || len(w.items) >= cfg.BatchRecords
	due := time.Since(w.items[0].at) >= cfg.Linger
	if !full && !due && !force {
		return nil
	}
	n, size := 0, int64(0)
	for n < len(w.items) && n < cfg.BatchRecords {
		if n > 0 && size+w.items[n].size > int64(cfg.BatchBytes) {
			break
		}
		size += w.items[n].size
		n++
	}
	out := append([]*item(nil), w.items[:n]...)
	w.items = w.items[n:]
	w.bytes -= size
	return out
}

func (w *worker) nextDue() (time.Duration, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.items) == 0 {
		return 0, false
	}
	d := w.p.cfg.Linger - time.Since(w.items[0].at)
	if d < 0 {
		d = 0
	}
	return d, true
}

func (w *worker) run() {
	defer w.p.wg.Done()
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		force := w.p.flushN.Load() > 0
		if batch := w.take(force); batch != nil {
			w.deliver(batch)
			continue
		}
		wait := time.Hour
		if d, ok := w.nextDue(); ok {
			wait = d
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(wait)
		select {
		case <-w.wake:
		case <-timer.C:
		case <-w.p.stop:
			w.failAll(ErrClosed)
			return
		}
	}
}

func (w *worker) failAll(err error) {
	w.mu.Lock()
	items := w.items
	w.items, w.bytes = nil, 0
	w.mu.Unlock()
	w.finish(items, nil, err)
}

// finish runs callbacks and releases buffer space.
func (w *worker) finish(items []*item, res []Result, err error) {
	if len(items) == 0 {
		return
	}
	var bytes int64
	for i, it := range items {
		bytes += it.size
		if it.cb != nil {
			if err != nil {
				it.cb(Result{Topic: w.tp.Topic, Partition: w.tp.Partition, Offset: -1}, err)
			} else {
				it.cb(res[i], nil)
			}
		}
	}
	w.p.complete(bytes, len(items))
}

// deliver sends one batch until it is acknowledged, fails permanently or the
// delivery time runs out. The encoded bytes, producer id and sequence are fixed
// before the first attempt so that every retry is the same batch.
func (w *worker) deliver(items []*item) {
	p := w.p
	ctx, cancel := context.WithTimeout(context.Background(), p.cfg.Delivery)
	defer cancel()
	recs := make([]record.Record, len(items))
	for i, it := range items {
		recs[i] = it.rec
	}
	b := record.NewBatch(recs, p.cfg.Compression)
	var gen int
	var seq int32
	if p.cfg.Idempotent {
		pid, g, err := p.producerID(ctx)
		if err != nil {
			w.finish(items, nil, err)
			return
		}
		gen = g
		p.mu.Lock()
		seq = p.seqs[w.tp]
		p.mu.Unlock()
		b.ProducerID, b.BaseSeq = pid, seq
	}
	raw, err := record.Encode(b)
	if err != nil {
		w.finish(items, nil, err)
		return
	}
	req := cluster.ProduceReq{Topic: w.tp.Topic, Partition: w.tp.Partition, Batch: raw, Acks: p.cfg.Acks, ClientID: p.cfg.ClientID}
	body := wire.EncodeProduceReq(req)
	backoff := 20 * time.Millisecond
	var last error
	for {
		var resp cluster.ProduceResp
		addr, err := p.c.leaderAddr(ctx, w.tp.Topic, w.tp.Partition)
		if err == nil {
			var rb []byte
			rb, err = p.c.callAddr(ctx, addr, wire.APIProduce, body)
			if err == nil {
				resp, err = wire.DecodeProduceResp(rb)
			}
		}
		if err == nil {
			if resp.Err == cluster.ErrNone {
				res := make([]Result, len(items))
				for i := range items {
					off := int64(-1)
					if resp.BaseOffset >= 0 {
						off = resp.BaseOffset + int64(i)
					}
					res[i] = Result{Topic: w.tp.Topic, Partition: w.tp.Partition, Offset: off, Duplicate: resp.Duplicate}
				}
				if p.cfg.Idempotent {
					p.mu.Lock()
					p.seqs[w.tp] = seq + int32(len(items))
					p.mu.Unlock()
				}
				w.finish(items, res, nil)
				return
			}
			last = &Error{Code: resp.Err, Op: "produce"}
			if resp.Err == cluster.ErrOutOfOrderSequence && p.cfg.Idempotent {
				// The broker no longer agrees with this producer's sequence (it lost
				// the producer's state). The batch's fate is unknown: report it and
				// start over with a new producer id.
				p.resetPID(gen)
				w.finish(items, nil, last)
				return
			}
			if !resp.Err.Retriable() {
				w.finish(items, nil, last)
				return
			}
			if resp.ThrottleMs > 0 {
				backoff = time.Duration(resp.ThrottleMs) * time.Millisecond
			}
		} else {
			last = err
			var ce *Error
			if errors.As(err, &ce) && !ce.Retriable() {
				w.finish(items, nil, err)
				return
			}
		}
		p.c.invalidate()
		select {
		case <-ctx.Done():
			if p.cfg.Idempotent {
				// A request may have been stored although no response arrived.
				// The next batch must not reuse these sequence numbers: a broker
				// that stored this batch would take the new one for a retry,
				// answer success and drop it. A new producer id starts every
				// partition again from sequence zero.
				p.resetPID(gen)
			}
			w.finish(items, nil, deliveryErr(last))
			return
		case <-time.After(backoff):
		}
		if backoff < time.Second {
			backoff *= 2
		}
	}
}

func deliveryErr(last error) error {
	if last == nil {
		last = context.DeadlineExceeded
	}
	return &DeliveryError{Cause: last}
}

// DeliveryError reports that a batch could not be delivered within the
// delivery timeout. Without idempotence the batch may nonetheless have been
// stored.
type DeliveryError struct{ Cause error }

func (e *DeliveryError) Error() string { return "streamforge: delivery timed out: " + e.Cause.Error() }
func (e *DeliveryError) Unwrap() error { return e.Cause }
