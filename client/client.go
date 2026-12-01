// Package client is the Go client for stream.forge: administration, a batching
// producer with optional idempotence, and a consumer with group coordination.
//
// # Delivery semantics
//
// A producer with acks=all and no idempotence retries a batch whose outcome it
// does not know, so a record can be stored more than once (at least once). An
// idempotent producer attaches a producer id and a sequence number to every
// batch; the broker recognises a retried batch and stores it once, for as long
// as it still holds that producer's state and the producer process lives. A
// consumer that commits offsets after processing a record sees it at least once.
// stream.forge makes no exactly-once claim beyond that: a consumer that wants it
// must make its processing idempotent or store its results and its offsets
// atomically.
package client

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"streamforge/internal/cluster"
	"streamforge/internal/wire"
)

// Re-exported protocol types, so that callers outside this module can name them.
type (
	// ErrCode is a broker error code.
	ErrCode = cluster.ErrCode
	// TP identifies a topic partition.
	TP = cluster.TP
	// TopicConfig configures a topic.
	TopicConfig = cluster.TopicConfig
	// Acks is the producer acknowledgement level.
	Acks = cluster.Acks
	// Metadata describes brokers, topics and partition leaders.
	Metadata = cluster.MetadataResp
	// Status is the local state of one broker.
	Status = wire.StatusInfo
)

// Acknowledgement levels.
const (
	AcksNone   = cluster.AcksNone
	AcksLeader = cluster.AcksLeader
	AcksAll    = cluster.AcksAll
)

// Offset specifiers for ListOffset.
const (
	Earliest = cluster.OffsetEarliest
	Latest   = cluster.OffsetLatest
)

// Error is a failure reported by a broker.
type Error struct {
	Code ErrCode
	Op   string
}

func (e *Error) Error() string { return fmt.Sprintf("streamforge: %s: %s", e.Op, e.Code) }

// Is makes errors.Is(err, client.ErrCode) work against an ErrCode value.
func (e *Error) Is(target error) bool {
	c, ok := target.(ErrCode)
	return ok && c == e.Code
}

// Retriable reports whether the same request may succeed if retried.
func (e *Error) Retriable() bool { return e.Code.Retriable() }

var (
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("streamforge: client closed")
	// ErrBufferFull is returned by a non-blocking producer whose buffer is full.
	ErrBufferFull = errors.New("streamforge: producer buffer full")
)

// Config configures a Client.
type Config struct {
	Brokers  []string // bootstrap addresses
	ClientID string
	User     string
	Secret   string
	TLS      *tls.Config

	DialTimeout    time.Duration // default 3s
	RequestTimeout time.Duration // default 15s
	MaxFrame       int
}

func (c *Config) defaults() {
	if c.DialTimeout <= 0 {
		c.DialTimeout = 3 * time.Second
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 15 * time.Second
	}
	if c.MaxFrame <= 0 {
		c.MaxFrame = wire.DefaultMaxFrame
	}
	if c.ClientID == "" {
		c.ClientID = "streamforge-go"
	}
}

// Client holds connections to the brokers and a metadata cache.
type Client struct {
	cfg Config

	mu       sync.Mutex
	conns    map[string]*conn
	tcache   map[string]cachedTopic // topic metadata learned from any Metadata call
	brokers  map[int32]string
	closed   bool
	nextBoot int
}

// New creates a client. Connections are made on demand.
func New(cfg Config) (*Client, error) {
	cfg.defaults()
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("streamforge: no bootstrap brokers configured")
	}
	return &Client{cfg: cfg, conns: map[string]*conn{}, brokers: map[int32]string{}, tcache: map[string]cachedTopic{}}, nil
}

// Close closes every connection.
func (c *Client) Close() {
	c.mu.Lock()
	c.closed = true
	conns := c.conns
	c.conns = map[string]*conn{}
	c.mu.Unlock()
	for _, cn := range conns {
		cn.close(ErrClosed)
	}
}

// conn multiplexes requests over one connection.
type conn struct {
	c       net.Conn
	wmu     sync.Mutex
	mu      sync.Mutex
	pending map[uint32]chan []byte
	corr    atomic.Uint32
	dead    error
	max     int
}

func (c *Client) dial(addr string) (*conn, error) {
	d := net.Dialer{Timeout: c.cfg.DialTimeout}
	var nc net.Conn
	var err error
	if c.cfg.TLS != nil {
		nc, err = tls.DialWithDialer(&d, "tcp", addr, c.cfg.TLS)
	} else {
		nc, err = d.Dial("tcp", addr)
	}
	if err != nil {
		return nil, err
	}
	br := bufio.NewReaderSize(nc, 64<<10)
	if _, err := wire.ClientHandshake(nc, br, wire.KindClient, c.cfg.User, c.cfg.Secret, 0, c.cfg.DialTimeout); err != nil {
		nc.Close()
		return nil, err
	}
	cn := &conn{c: nc, pending: map[uint32]chan []byte{}, max: c.cfg.MaxFrame}
	go cn.readLoop(br)
	return cn, nil
}

func (cn *conn) readLoop(br *bufio.Reader) {
	for {
		frame, err := wire.ReadFrame(br, cn.max)
		if err != nil {
			cn.close(err)
			return
		}
		corr, body, err := wire.DecodeResponse(frame)
		if err != nil {
			cn.close(err)
			return
		}
		cn.mu.Lock()
		ch := cn.pending[corr]
		delete(cn.pending, corr)
		cn.mu.Unlock()
		if ch != nil {
			ch <- body
		}
	}
}

func (cn *conn) close(err error) {
	cn.mu.Lock()
	if cn.dead != nil {
		cn.mu.Unlock()
		return
	}
	cn.dead = err
	pend := cn.pending
	cn.pending = map[uint32]chan []byte{}
	cn.mu.Unlock()
	cn.c.Close()
	for _, ch := range pend {
		close(ch)
	}
}

func (cn *conn) alive() bool {
	cn.mu.Lock()
	defer cn.mu.Unlock()
	return cn.dead == nil
}

func (cn *conn) call(ctx context.Context, api uint8, body []byte) ([]byte, error) {
	corr := cn.corr.Add(1)
	ch := make(chan []byte, 1)
	cn.mu.Lock()
	if cn.dead != nil {
		err := cn.dead
		cn.mu.Unlock()
		return nil, err
	}
	cn.pending[corr] = ch
	cn.mu.Unlock()
	cn.wmu.Lock()
	if dl, ok := ctx.Deadline(); ok {
		cn.c.SetWriteDeadline(dl)
	} else {
		cn.c.SetWriteDeadline(time.Now().Add(30 * time.Second))
	}
	err := wire.WriteFrame(cn.c, wire.EncodeRequest(api, corr, body))
	cn.wmu.Unlock()
	if err != nil {
		cn.close(err)
		return nil, err
	}
	select {
	case b, ok := <-ch:
		if !ok {
			cn.mu.Lock()
			err := cn.dead
			cn.mu.Unlock()
			if err == nil {
				err = ErrClosed
			}
			return nil, err
		}
		return b, nil
	case <-ctx.Done():
		cn.mu.Lock()
		delete(cn.pending, corr)
		cn.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (c *Client) connTo(addr string) (*conn, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	cn := c.conns[addr]
	c.mu.Unlock()
	if cn != nil && cn.alive() {
		return cn, nil
	}
	cn, err := c.dial(addr)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		cn.close(ErrClosed)
		return nil, ErrClosed
	}
	if old := c.conns[addr]; old != nil && old.alive() {
		c.mu.Unlock()
		cn.close(nil)
		return old, nil
	}
	c.conns[addr] = cn
	c.mu.Unlock()
	return cn, nil
}

// callAddr sends a request to a specific broker address.
func (c *Client) callAddr(ctx context.Context, addr string, api uint8, body []byte) ([]byte, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.RequestTimeout)
		defer cancel()
	}
	cn, err := c.connTo(addr)
	if err != nil {
		return nil, err
	}
	return cn.call(ctx, api, body)
}

// anyAddr returns known broker addresses, the bootstrap list last, starting at a
// rotating position so that load and failures spread.
func (c *Client) candidates() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	seen := map[string]bool{}
	for _, a := range c.brokers {
		if !seen[a] {
			seen[a] = true
			out = append(out, a)
		}
	}
	for _, a := range c.cfg.Brokers {
		if !seen[a] {
			seen[a] = true
			out = append(out, a)
		}
	}
	if len(out) > 1 {
		c.nextBoot++
		k := c.nextBoot % len(out)
		out = append(out[k:], out[:k]...)
	}
	return out
}

// callAny sends a request to the first broker that answers.
func (c *Client) callAny(ctx context.Context, api uint8, body []byte) ([]byte, error) {
	var last error
	for _, a := range c.candidates() {
		b, err := c.callAddr(ctx, a, api, body)
		if err == nil {
			return b, nil
		}
		last = err
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	if last == nil {
		last = errors.New("streamforge: no brokers reachable")
	}
	return nil, last
}

func (c *Client) brokerAddr(id int32) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	a, ok := c.brokers[id]
	return a, ok
}

// Metadata fetches cluster metadata for the named topics (all when none) and
// refreshes the client's broker table.
func (c *Client) Metadata(ctx context.Context, topics ...string) (*Metadata, error) {
	b, err := c.callAny(ctx, wire.APIMetadata, wire.EncodeMetadataReq(topics))
	if err != nil {
		return nil, err
	}
	return c.absorb(b)
}

// metadataAt asks one specific broker.
func (c *Client) metadataAt(ctx context.Context, addr string, topics ...string) (*Metadata, error) {
	b, err := c.callAddr(ctx, addr, wire.APIMetadata, wire.EncodeMetadataReq(topics))
	if err != nil {
		return nil, err
	}
	return c.absorb(b)
}

// absorb decodes a metadata response and updates the broker table and the topic cache.
func (c *Client) absorb(b []byte) (*Metadata, error) {
	m, err := wire.DecodeMetadataResp(b)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	for _, br := range m.Brokers {
		if br.Addr != "" {
			c.brokers[br.ID] = br.Addr
		}
	}
	now := time.Now()
	for i := range m.Topics {
		if m.Topics[i].Err == cluster.ErrNone {
			c.tcache[m.Topics[i].Name] = cachedTopic{info: m.Topics[i], at: now}
		}
	}
	c.mu.Unlock()
	return &m, nil
}

// controllerCall sends a request that only the controller can answer, following
// not-controller hints and retrying transient failures until ctx ends.
func (c *Client) controllerCall(ctx context.Context, api uint8, body []byte, parse func([]byte) (ErrCode, int32, error), op string) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.RequestTimeout)
		defer cancel()
	}
	hint := int32(0)
	backoff := 20 * time.Millisecond
	var last error
	for {
		var resp []byte
		var err error
		if addr, ok := c.brokerAddr(hint); ok && hint > 0 {
			resp, err = c.callAddr(ctx, addr, api, body)
		} else {
			resp, err = c.callAny(ctx, api, body)
		}
		if err == nil {
			code, ctl, perr := parse(resp)
			if perr != nil {
				return perr
			}
			if code == cluster.ErrNone {
				return nil
			}
			last = &Error{Code: code, Op: op}
			if !code.Retriable() {
				return last
			}
			hint = ctl
			if hint <= 0 {
				c.Metadata(ctx)
			}
		} else {
			last = err
			hint = 0
		}
		select {
		case <-ctx.Done():
			if last != nil {
				return last
			}
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 500*time.Millisecond {
			backoff *= 2
		}
	}
}

// CreateTopic creates a topic. An existing topic is reported as an *Error with
// code ErrTopicExists.
func (c *Client) CreateTopic(ctx context.Context, name string, cfg TopicConfig) error {
	return c.controllerCall(ctx, wire.APICreateTopic, wire.EncodeCreateTopicReq(wire.CreateTopicReq{Name: name, Config: cfg}),
		func(b []byte) (ErrCode, int32, error) {
			r, err := wire.DecodeCreateTopicResp(b)
			return r.Err, r.Controller, err
		}, "create topic")
}

// Reassign sets the target replica set of a partition. The move happens in the
// background; poll Metadata until Target is empty to see it finish.
func (c *Client) Reassign(ctx context.Context, topic string, partition int32, target []int32) error {
	return c.controllerCall(ctx, wire.APIReassign, wire.EncodeReassignReq(wire.ReassignReq{Topic: topic, Partition: partition, Target: target}),
		func(b []byte) (ErrCode, int32, error) {
			r, err := wire.DecodeAdminResp(b)
			return r.Err, r.Controller, err
		}, "reassign")
}

// Status asks one broker for its local state (administrators only).
func (c *Client) Status(ctx context.Context, addr string) (*Status, error) {
	b, err := c.callAddr(ctx, addr, wire.APIStatus, nil)
	if err != nil {
		return nil, err
	}
	s, err := wire.DecodeStatusResp(b)
	if err != nil {
		return nil, err
	}
	if s.ID == 0 { // a broker id is never zero; the broker answers an unauthorised caller with an empty status
		return nil, &Error{Code: cluster.ErrForbidden, Op: "status"}
	}
	return &s, nil
}

// Ping checks that a broker answers.
func (c *Client) Ping(ctx context.Context, addr string) error {
	_, err := c.callAddr(ctx, addr, wire.APIPing, nil)
	return err
}

// ListOffset resolves Earliest, Latest or a timestamp (milliseconds) to an
// offset of a partition, asking its leader.
func (c *Client) ListOffset(ctx context.Context, topic string, partition int32, spec int64) (int64, error) {
	var out int64
	err := c.leaderCall(ctx, topic, partition, wire.APIListOffsets, wire.EncodeListOffsetsReq(wire.ListOffsetsReq{Topic: topic, Partition: partition, Spec: spec}),
		func(b []byte) (ErrCode, int32, error) {
			r, err := wire.DecodeListOffsetsResp(b)
			out = r.Offset
			return r.Err, r.Leader, err
		}, "list offsets")
	return out, err
}

// leaderCall sends a request to the partition leader, refreshing metadata and
// retrying while the leader moves.
func (c *Client) leaderCall(ctx context.Context, topic string, part int32, api uint8, body []byte, parse func([]byte) (ErrCode, int32, error), op string) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.RequestTimeout)
		defer cancel()
	}
	backoff := 20 * time.Millisecond
	var last error
	for {
		addr, err := c.leaderAddr(ctx, topic, part)
		if err == nil {
			var resp []byte
			resp, err = c.callAddr(ctx, addr, api, body)
			if err == nil {
				code, _, perr := parse(resp)
				if perr != nil {
					return perr
				}
				if code == cluster.ErrNone {
					return nil
				}
				last = &Error{Code: code, Op: op}
				if !code.Retriable() {
					return last
				}
			} else {
				last = err
			}
		} else {
			last = err
			var ce *Error
			if errors.As(err, &ce) && !ce.Retriable() {
				return err
			}
		}
		c.invalidate()
		select {
		case <-ctx.Done():
			if last != nil {
				return last
			}
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 500*time.Millisecond {
			backoff *= 2
		}
	}
}

func (c *Client) invalidate() {
	c.mu.Lock()
	c.tcache = map[string]cachedTopic{}
	c.mu.Unlock()
}

// cachedTopic is a topic's metadata and when it was fetched. A producer or
// consumer asks for it on every batch or fetch, so it is cached for a short time
// and dropped whenever a request fails.
type cachedTopic struct {
	info cluster.TopicInfo
	at   time.Time
}

const topicMetaTTL = 30 * time.Second

// topicMeta returns the (possibly cached) metadata of one topic.
func (c *Client) topicMeta(ctx context.Context, topic string, fresh bool) (*cluster.TopicInfo, error) {
	if !fresh {
		c.mu.Lock()
		ct, ok := c.tcache[topic]
		c.mu.Unlock()
		if ok && time.Since(ct.at) < topicMetaTTL {
			info := ct.info
			return &info, nil
		}
	}
	nm, err := c.Metadata(ctx, topic)
	if err != nil {
		return nil, err
	}
	for i := range nm.Topics {
		if nm.Topics[i].Name == topic {
			if nm.Topics[i].Err == cluster.ErrUnknownTopic {
				// Any broker may answer metadata, and a follower of the metadata group
				// can be a moment behind a topic that was just created. The controller
				// has the committed state: ask it before concluding that the topic
				// does not exist, so that a topic created through this client or any
				// other is visible immediately after the creation was acknowledged.
				if t := c.askController(ctx, nm.Controller, topic); t != nil {
					return t, nil
				}
			}
			if nm.Topics[i].Err != cluster.ErrNone {
				return nil, &Error{Code: nm.Topics[i].Err, Op: "metadata " + topic}
			}
			return &nm.Topics[i], nil
		}
	}
	return nil, &Error{Code: cluster.ErrUnknownTopic, Op: "metadata " + topic}
}

// askController returns the topic's metadata as the controller reports it, or
// nil when the controller is unknown, unreachable or also does not know the topic.
func (c *Client) askController(ctx context.Context, controller int32, topic string) *cluster.TopicInfo {
	if controller <= 0 {
		return nil
	}
	addr, ok := c.brokerAddr(controller)
	if !ok {
		return nil
	}
	m, err := c.metadataAt(ctx, addr, topic)
	if err != nil {
		return nil
	}
	for i := range m.Topics {
		if m.Topics[i].Name == topic && m.Topics[i].Err == cluster.ErrNone {
			return &m.Topics[i]
		}
	}
	return nil
}

// leaderAddr resolves the address of the broker leading a partition.
func (c *Client) leaderAddr(ctx context.Context, topic string, part int32) (string, error) {
	for attempt := 0; attempt < 2; attempt++ {
		t, err := c.topicMeta(ctx, topic, attempt > 0)
		if err != nil {
			return "", err
		}
		if int(part) < 0 || int(part) >= len(t.Partitions) {
			return "", &Error{Code: cluster.ErrUnknownPartition, Op: "locate " + topic}
		}
		l := t.Partitions[part].Leader
		if l > 0 {
			if a, ok := c.brokerAddr(l); ok {
				return a, nil
			}
		}
		c.invalidate()
	}
	return "", &Error{Code: cluster.ErrUnavailable, Op: "locate leader of " + topic}
}

// PartitionCount returns the number of partitions of a topic, retrying while a
// broker reports its metadata as not yet current.
func (c *Client) PartitionCount(ctx context.Context, topic string) (int, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.RequestTimeout)
		defer cancel()
	}
	for fresh := false; ; fresh = true {
		t, err := c.topicMeta(ctx, topic, fresh)
		if err == nil {
			return len(t.Partitions), nil
		}
		var ce *Error
		if !errors.As(err, &ce) || !ce.Retriable() {
			return 0, err
		}
		select {
		case <-ctx.Done():
			return 0, err
		case <-time.After(50 * time.Millisecond):
		}
	}
}
