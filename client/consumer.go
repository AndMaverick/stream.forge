package client

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"streamforge/internal/cluster"
	"streamforge/internal/record"
	"streamforge/internal/wire"
)

// Record is a consumed message.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp int64 // milliseconds since the epoch
	Key       []byte
	Value     []byte // nil for a tombstone
	Headers   []Header
}

// ConsumerConfig configures a Consumer.
type ConsumerConfig struct {
	// Group names the consumer group. With Topics set the consumer joins the
	// group and the broker assigns partitions. With Group set and no Topics the
	// consumer is standalone: it reads the partitions given to Assign and only
	// uses the group name to store offsets.
	Group  string
	Topics []string

	SessionTimeout    time.Duration // default 10s
	HeartbeatInterval time.Duration // default SessionTimeout/3
	Assignor          string        // "range" (default), "roundrobin" or "sticky"

	// StartFrom is used for a partition with no committed offset, and after an
	// offset-out-of-range reset: Earliest (default) or Latest.
	StartFrom int64

	MaxPollRecords int           // default 500
	FetchMaxBytes  int32         // per partition request, default 1 MiB
	FetchMaxWait   time.Duration // default 250ms
	// BufferBytes bounds the fetched but not yet returned bytes per consumer;
	// fetching pauses when it is reached (flow control). Default 16 MiB.
	BufferBytes int64

	// OnAssigned and OnRevoked run on the group goroutine around a rebalance;
	// they must not call Poll.
	OnAssigned func([]TP)
	OnRevoked  func([]TP)
	ClientID   string
}

func (c *ConsumerConfig) defaults() {
	if c.SessionTimeout <= 0 {
		c.SessionTimeout = 10 * time.Second
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = c.SessionTimeout / 3
	}
	if c.StartFrom == 0 {
		c.StartFrom = Earliest
	}
	if c.MaxPollRecords <= 0 {
		c.MaxPollRecords = 500
	}
	if c.FetchMaxBytes <= 0 {
		c.FetchMaxBytes = 1 << 20
	}
	if c.FetchMaxWait <= 0 {
		c.FetchMaxWait = 250 * time.Millisecond
	}
	if c.BufferBytes <= 0 {
		c.BufferBytes = 16 << 20
	}
	if c.Assignor == "" {
		c.Assignor = "range"
	}
	if c.ClientID == "" {
		c.ClientID = "streamforge-consumer"
	}
}

// ErrRebalanced is returned by Commit when the consumer's partitions changed
// while it was processing and the offsets it tried to commit are stale.
var ErrRebalanced = errors.New("streamforge: group rebalanced, commit rejected")

// Consumer reads records from partitions, as a group member or standalone.
//
// Commit after processing gives at-least-once delivery: records returned by Poll
// and not yet committed are delivered again after a crash or a rebalance.
type Consumer struct {
	c   *Client
	cfg ConsumerConfig

	mu       sync.Mutex
	parts    map[TP]*partState
	order    []TP // stable iteration order for fairness
	rot      int
	buffered int64
	notify   chan struct{} // closed and replaced when records arrive or state changes
	room     chan struct{} // closed and replaced when buffer space frees up
	member   string
	gen      int32
	closed   bool
	resets   int
	err      error // fatal error reported by Poll

	stop chan struct{}
	wg   sync.WaitGroup
}

type partState struct {
	tp        TP
	pos       int64 // next offset to fetch
	next      int64 // next offset to hand to the caller
	committed int64 // last offset committed through this consumer, -1 if none
	epoch     int   // incremented by Seek; fetch results of an older epoch are dropped
	paused    bool
	buf       []Record
	bytes     int64
	cancel    context.CancelFunc
}

// NewConsumer creates a consumer. With a group and topics it joins the group
// before returning, so Assignment is populated.
func (c *Client) NewConsumer(ctx context.Context, cfg ConsumerConfig) (*Consumer, error) {
	cfg.defaults()
	if cfg.Group == "" && len(cfg.Topics) > 0 {
		return nil, errors.New("streamforge: Topics requires a Group")
	}
	k := &Consumer{c: c, cfg: cfg, parts: map[TP]*partState{}, notify: make(chan struct{}), room: make(chan struct{}), stop: make(chan struct{})}
	if cfg.Group != "" && len(cfg.Topics) > 0 {
		if err := k.join(ctx); err != nil {
			return nil, err
		}
		k.wg.Add(1)
		go k.heartbeatLoop()
	}
	return k, nil
}

func (k *Consumer) broadcast() {
	close(k.notify)
	k.notify = make(chan struct{})
}

// Assignment returns the partitions currently assigned, sorted.
func (k *Consumer) Assignment() []TP {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := append([]TP(nil), k.order...)
	sortTPs(out)
	return out
}

func sortTPs(t []TP) {
	sort.Slice(t, func(i, j int) bool {
		if t[i].Topic != t[j].Topic {
			return t[i].Topic < t[j].Topic
		}
		return t[i].Partition < t[j].Partition
	})
}

// MemberID returns the group member id ("" for a standalone consumer).
func (k *Consumer) MemberID() string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.member
}

// Resets counts offset-out-of-range resets performed so far.
func (k *Consumer) Resets() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.resets
}

// Assign sets the partitions of a standalone consumer. The start position of
// each is the committed offset of the group when there is one, otherwise
// StartFrom.
func (k *Consumer) Assign(ctx context.Context, tps ...TP) error {
	if len(k.cfg.Topics) > 0 {
		return errors.New("streamforge: Assign on a group-managed consumer")
	}
	return k.setAssignment(ctx, tps)
}

// setAssignment makes tps the assignment, keeping state of retained partitions.
func (k *Consumer) setAssignment(ctx context.Context, tps []TP) error {
	want := map[TP]bool{}
	for _, tp := range tps {
		want[tp] = true
	}
	k.mu.Lock()
	var add []TP
	var drop []TP
	for tp := range want {
		if k.parts[tp] == nil {
			add = append(add, tp)
		}
	}
	for tp := range k.parts {
		if !want[tp] {
			drop = append(drop, tp)
		}
	}
	k.mu.Unlock()
	sortTPs(add)
	sortTPs(drop)
	if len(drop) > 0 && k.cfg.OnRevoked != nil {
		k.cfg.OnRevoked(drop)
	}
	starts := map[TP]int64{}
	if len(add) > 0 {
		committed := map[TP]int64{}
		if k.cfg.Group != "" {
			var err error
			committed, err = k.fetchCommitted(ctx, add)
			if err != nil {
				return err
			}
		}
		for _, tp := range add {
			if off, ok := committed[tp]; ok && off >= 0 {
				starts[tp] = off
				continue
			}
			off, err := k.c.ListOffset(ctx, tp.Topic, tp.Partition, k.cfg.StartFrom)
			if err != nil {
				return err
			}
			starts[tp] = off
		}
	}
	k.mu.Lock()
	for _, tp := range drop {
		k.dropLocked(tp)
	}
	for _, tp := range add {
		if k.closed {
			break
		}
		k.startLocked(tp, starts[tp])
	}
	k.broadcast()
	k.mu.Unlock()
	if len(add) > 0 && k.cfg.OnAssigned != nil {
		k.cfg.OnAssigned(add)
	}
	return nil
}

func (k *Consumer) startLocked(tp TP, off int64) {
	ctx, cancel := context.WithCancel(context.Background())
	ps := &partState{tp: tp, pos: off, next: off, committed: -1, cancel: cancel}
	k.parts[tp] = ps
	k.order = append(k.order, tp)
	k.wg.Add(1)
	go k.fetchLoop(ctx, ps)
}

func (k *Consumer) dropLocked(tp TP) {
	ps := k.parts[tp]
	if ps == nil {
		return
	}
	ps.cancel()
	k.buffered -= ps.bytes
	delete(k.parts, tp)
	for i, o := range k.order {
		if o == tp {
			k.order = append(k.order[:i], k.order[i+1:]...)
			break
		}
	}
	close(k.room)
	k.room = make(chan struct{})
}

func (k *Consumer) fetchCommitted(ctx context.Context, tps []TP) (map[TP]int64, error) {
	var out map[TP]int64
	err := k.c.controllerCall(ctx, wire.APIFetchOffsets, wire.EncodeFetchOffsetsReq(wire.FetchOffsetsReq{Group: k.cfg.Group, Partitions: tps}),
		func(b []byte) (ErrCode, int32, error) {
			r, err := wire.DecodeFetchOffsetsResp(b)
			out = r.Offsets
			return r.Err, r.Controller, err
		}, "fetch offsets")
	return out, err
}

// ---- group membership ----

func (k *Consumer) join(ctx context.Context) error {
	var resp cluster.JoinGroupResp
	k.mu.Lock()
	member := k.member
	k.mu.Unlock()
	req := cluster.JoinGroupReq{Group: k.cfg.Group, Member: member, Topics: k.cfg.Topics, SessionMs: k.cfg.SessionTimeout.Milliseconds(), Assignor: k.cfg.Assignor}
	err := k.c.controllerCall(ctx, wire.APIJoinGroup, wire.EncodeJoinGroupReq(req), func(b []byte) (ErrCode, int32, error) {
		r, err := wire.DecodeJoinGroupResp(b)
		resp = r
		return r.Err, r.Controller, err
	}, "join group")
	if err != nil {
		return err
	}
	k.mu.Lock()
	k.member, k.gen = resp.Member, resp.Generation
	k.mu.Unlock()
	return k.setAssignment(ctx, resp.Assignment)
}

func (k *Consumer) heartbeatLoop() {
	defer k.wg.Done()
	t := time.NewTicker(k.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-k.stop:
			return
		case <-t.C:
		}
		k.mu.Lock()
		member, gen := k.member, k.gen
		k.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), k.cfg.SessionTimeout)
		var resp cluster.GroupResp
		err := k.callController(ctx, wire.APIHeartbeat, wire.EncodeGroupReq(wire.GroupReq{Group: k.cfg.Group, Member: member, Generation: gen}), &resp)
		if err == nil && (resp.Err == cluster.ErrIllegalGeneration || resp.Err == cluster.ErrUnknownMember) {
			// The group changed or the session expired: rejoin to learn the
			// new assignment. An unknown member rejoins with the same id.
			if resp.Err == cluster.ErrUnknownMember {
				k.mu.Lock()
				k.member = ""
				k.mu.Unlock()
			}
			err = k.join(ctx)
		}
		cancel()
		_ = err // transient failures are retried on the next beat
	}
}

// callController sends a request to the controller once (no retry loop), so the
// heartbeat does not outlive its interval; it follows one controller hint.
func (k *Consumer) callController(ctx context.Context, api uint8, body []byte, resp *cluster.GroupResp) error {
	b, err := k.c.callAny(ctx, api, body)
	if err != nil {
		return err
	}
	r, err := wire.DecodeGroupResp(b)
	if err != nil {
		return err
	}
	if r.Err == cluster.ErrNotController && r.Controller > 0 {
		if addr, ok := k.c.brokerAddr(r.Controller); ok {
			if b, err = k.c.callAddr(ctx, addr, api, body); err != nil {
				return err
			}
			if r, err = wire.DecodeGroupResp(b); err != nil {
				return err
			}
		}
	}
	*resp = r
	return nil
}

// ---- fetching ----

func (k *Consumer) fetchLoop(ctx context.Context, ps *partState) {
	defer k.wg.Done()
	backoff := 20 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		k.mu.Lock()
		for ctx.Err() == nil && (ps.paused || k.buffered >= k.cfg.BufferBytes) {
			room := k.room
			k.mu.Unlock()
			select {
			case <-room:
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
			k.mu.Lock()
		}
		pos, epoch := ps.pos, ps.epoch
		k.mu.Unlock()
		if ctx.Err() != nil {
			return
		}
		req := cluster.FetchReq{Topic: ps.tp.Topic, Partition: ps.tp.Partition, Offset: pos, MaxBytes: k.cfg.FetchMaxBytes,
			MaxWaitMs: int32(k.cfg.FetchMaxWait.Milliseconds()), ClientID: k.cfg.ClientID}
		fctx, cancel := context.WithTimeout(ctx, k.cfg.FetchMaxWait+k.c.cfg.RequestTimeout)
		resp, err := k.fetchOnce(fctx, ps.tp, req)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			var ce *Error
			if errors.As(err, &ce) && !ce.Retriable() && ce.Code != cluster.ErrOffsetOutOfRange {
				k.fail(err)
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff < time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = 20 * time.Millisecond
		if resp.Err == cluster.ErrOffsetOutOfRange {
			k.reset(ctx, ps, epoch, resp)
			continue
		}
		recs, next := decodeBatches(ps.tp, resp.Batches, pos)
		if next < resp.NextOffset && len(recs) == 0 && len(resp.Batches) > 0 {
			// Nothing decodable in a non-empty response: do not spin.
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			continue
		}
		k.mu.Lock()
		if ps.epoch == epoch && k.parts[ps.tp] == ps {
			if len(recs) > 0 {
				var n int64
				for i := range recs {
					n += int64(len(recs[i].Key) + len(recs[i].Value) + 32)
				}
				ps.buf = append(ps.buf, recs...)
				ps.bytes += n
				k.buffered += n
			}
			if next > ps.pos {
				ps.pos = next
			}
			if len(recs) > 0 {
				k.broadcast()
			}
		}
		k.mu.Unlock()
		if th := resp.ThrottleMs; th > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Duration(th) * time.Millisecond):
			}
		}
	}
}

func (k *Consumer) fetchOnce(ctx context.Context, tp TP, req cluster.FetchReq) (cluster.FetchResp, error) {
	addr, err := k.c.leaderAddr(ctx, tp.Topic, tp.Partition)
	if err != nil {
		k.c.invalidate()
		return cluster.FetchResp{}, err
	}
	b, err := k.c.callAddr(ctx, addr, wire.APIFetch, wire.EncodeFetchReq(req))
	if err != nil {
		k.c.invalidate()
		return cluster.FetchResp{}, err
	}
	r, err := wire.DecodeFetchResp(b)
	if err != nil {
		return r, err
	}
	switch r.Err {
	case cluster.ErrNone, cluster.ErrOffsetOutOfRange:
		return r, nil
	}
	k.c.invalidate()
	return r, &Error{Code: r.Err, Op: "fetch"}
}

// decodeBatches decodes records at or after from. It stops at an incomplete
// trailing batch. next is the offset after the last record covered, so that an
// empty batch range (compaction) is still skipped.
func decodeBatches(tp TP, data []byte, from int64) ([]Record, int64) {
	var out []Record
	next := from
	for len(data) > 0 {
		b, n, err := record.Decode(data)
		if err != nil {
			break
		}
		data = data[n:]
		for _, r := range b.Records {
			if r.Offset < from {
				continue
			}
			out = append(out, Record{Topic: tp.Topic, Partition: tp.Partition, Offset: r.Offset, Timestamp: r.Timestamp,
				Key: r.Key, Value: r.Value, Headers: r.Headers})
		}
		if e := b.LastOffset() + 1; e > next {
			next = e
		}
	}
	return out, next
}

// reset handles an offset outside the log: restart from StartFrom, or from the
// log start when retention has removed what the consumer wanted.
func (k *Consumer) reset(ctx context.Context, ps *partState, epoch int, resp cluster.FetchResp) {
	off := resp.StartOffset
	if k.cfg.StartFrom == Latest {
		off = resp.HighWater
	}
	k.mu.Lock()
	if ps.epoch == epoch && k.parts[ps.tp] == ps {
		k.buffered -= ps.bytes
		ps.buf, ps.bytes = nil, 0
		ps.pos, ps.next = off, off
		ps.committed = -1
		ps.epoch++
		k.resets++
		k.broadcast()
	}
	k.mu.Unlock()
}

func (k *Consumer) fail(err error) {
	k.mu.Lock()
	if k.err == nil {
		k.err = err
	}
	k.broadcast()
	k.mu.Unlock()
}

// ---- polling ----

// Poll returns up to MaxPollRecords records, waiting until some are available,
// ctx ends, or the consumer is closed. It returns ctx.Err() when ctx ends with
// nothing to return. A partition whose fetching failed permanently (for
// example an authorisation failure) makes Poll return that error.
func (k *Consumer) Poll(ctx context.Context) ([]Record, error) {
	for {
		k.mu.Lock()
		if k.closed {
			k.mu.Unlock()
			return nil, ErrClosed
		}
		if k.err != nil {
			err := k.err
			k.mu.Unlock()
			return nil, err
		}
		var out []Record
		n := len(k.order)
		for i := 0; i < n && len(out) < k.cfg.MaxPollRecords; i++ {
			ps := k.parts[k.order[(k.rot+i)%n]]
			if ps.paused || len(ps.buf) == 0 {
				continue
			}
			take := k.cfg.MaxPollRecords - len(out)
			if take > len(ps.buf) {
				take = len(ps.buf)
			}
			var bytes int64
			for _, r := range ps.buf[:take] {
				bytes += int64(len(r.Key) + len(r.Value) + 32)
			}
			out = append(out, ps.buf[:take]...)
			ps.buf = ps.buf[take:]
			ps.bytes -= bytes
			k.buffered -= bytes
			ps.next = out[len(out)-1].Offset + 1
		}
		if n > 0 {
			k.rot = (k.rot + 1) % n
		}
		if len(out) > 0 {
			close(k.room)
			k.room = make(chan struct{})
			k.mu.Unlock()
			return out, nil
		}
		notify := k.notify
		k.mu.Unlock()
		select {
		case <-notify:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-k.stop:
			return nil, ErrClosed
		}
	}
}

// Position returns the offset of the next record Poll will return for tp.
func (k *Consumer) Position(tp TP) (int64, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	ps := k.parts[tp]
	if ps == nil {
		return 0, false
	}
	return ps.next, true
}

// Seek moves a partition's position; buffered records of it are discarded.
func (k *Consumer) Seek(tp TP, offset int64) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	ps := k.parts[tp]
	if ps == nil {
		return errors.New("streamforge: partition not assigned")
	}
	k.buffered -= ps.bytes
	ps.buf, ps.bytes = nil, 0
	ps.pos, ps.next = offset, offset
	ps.committed = -1 // the position moved, so what was committed says nothing about it
	ps.epoch++
	close(k.room)
	k.room = make(chan struct{})
	return nil
}

// Pause stops fetching and returning records of the partitions (flow control).
func (k *Consumer) Pause(tps ...TP) { k.setPaused(true, tps) }

// Resume undoes Pause.
func (k *Consumer) Resume(tps ...TP) { k.setPaused(false, tps) }

func (k *Consumer) setPaused(v bool, tps []TP) {
	k.mu.Lock()
	for _, tp := range tps {
		if ps := k.parts[tp]; ps != nil {
			ps.paused = v
		}
	}
	close(k.room)
	k.room = make(chan struct{})
	k.broadcast()
	k.mu.Unlock()
}

// ---- committing ----

// Commit stores the position of every partition (the offset after the last
// record returned by Poll) as the group's committed offset. Call it after the
// returned records have been processed.
func (k *Consumer) Commit(ctx context.Context) error {
	k.mu.Lock()
	offs := map[TP]int64{}
	for tp, ps := range k.parts {
		if ps.next > ps.committed && ps.next > 0 {
			offs[tp] = ps.next
		}
	}
	k.mu.Unlock()
	if len(offs) == 0 {
		return nil
	}
	return k.CommitOffsets(ctx, offs)
}

// CommitOffsets stores explicit offsets (the next offset to read per partition).
func (k *Consumer) CommitOffsets(ctx context.Context, offs map[TP]int64) error {
	if k.cfg.Group == "" {
		return errors.New("streamforge: commit needs a Group")
	}
	k.mu.Lock()
	member, gen := k.member, k.gen
	k.mu.Unlock()
	if len(k.cfg.Topics) == 0 {
		member, gen = "", -1
	}
	err := k.c.controllerCall(ctx, wire.APICommit, wire.EncodeCommitReq(cluster.CommitReq{Group: k.cfg.Group, Member: member, Generation: gen, Offsets: offs}),
		func(b []byte) (ErrCode, int32, error) {
			r, err := wire.DecodeGroupResp(b)
			return r.Err, r.Controller, err
		}, "commit")
	if err != nil {
		var ce *Error
		if errors.As(err, &ce) && (ce.Code == cluster.ErrIllegalGeneration || ce.Code == cluster.ErrUnknownMember || ce.Code == cluster.ErrNotAssigned) {
			return fmt.Errorf("%w: %v", ErrRebalanced, err)
		}
		return err
	}
	k.mu.Lock()
	for tp, off := range offs {
		if ps := k.parts[tp]; ps != nil && off > ps.committed {
			ps.committed = off
		}
	}
	k.mu.Unlock()
	return nil
}

// Committed returns the group's committed offsets for the partitions (-1 when
// none).
func (k *Consumer) Committed(ctx context.Context, tps ...TP) (map[TP]int64, error) {
	return k.fetchCommitted(ctx, tps)
}

// Close leaves the group (so that its partitions are reassigned at once) and
// stops all background work. Uncommitted positions are not committed.
func (k *Consumer) Close(ctx context.Context) error {
	k.mu.Lock()
	if k.closed {
		k.mu.Unlock()
		return nil
	}
	k.closed = true
	close(k.stop)
	member := k.member
	for _, ps := range k.parts {
		ps.cancel()
	}
	k.broadcast()
	k.mu.Unlock()
	k.wg.Wait()
	if k.cfg.Group != "" && len(k.cfg.Topics) > 0 && member != "" {
		return k.c.controllerCall(ctx, wire.APILeaveGroup, wire.EncodeGroupReq(wire.GroupReq{Group: k.cfg.Group, Member: member}),
			func(b []byte) (ErrCode, int32, error) {
				r, err := wire.DecodeGroupResp(b)
				if r.Err == cluster.ErrUnknownMember {
					r.Err = cluster.ErrNone
				}
				return r.Err, r.Controller, err
			}, "leave group")
	}
	return nil
}
