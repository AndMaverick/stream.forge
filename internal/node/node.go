// Package node runs a broker as a network service: the TCP listener that
// speaks the wire protocol to clients and to other brokers, the single event
// loop that owns the broker state machine, and the HTTP health and metrics
// endpoints.
//
// All broker state is touched by exactly one goroutine, the event loop. Network
// goroutines only decode frames, hand closures to the loop and write the
// responses the loop produces; they never block the loop.
package node

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"streamforge/internal/cluster"
	"streamforge/internal/vfs"
	"streamforge/internal/wire"
)

// Config configures a Node.
type Config struct {
	ID        int32
	Listen    string           // address for clients and peers, for example 127.0.0.1:9092
	Advertise string           // address other brokers and clients use, defaults to the bound address
	Peers     map[int32]string // every broker including this one (id to advertised address)
	DataDir   string
	HTTPAddr  string // health and metrics, empty disables

	// Auth enables authentication and access control. A nil Auth is only
	// accepted with AllowAnonymous, and then only for a single broker cluster
	// because peers cannot authenticate without a cluster key.
	Auth           *wire.Auth
	AllowAnonymous bool
	TLS            *tls.Config // server side, nil for plaintext
	PeerTLS        *tls.Config // used when dialing other brokers, nil for plaintext

	Logger *slog.Logger
	Broker cluster.Config // tuning knobs; ID, Peers, Dir, FS, Now, Send, Async, Log are set by the node

	FS               vfs.FS // defaults to the operating system filesystem
	TickInterval     time.Duration
	MaxFrame         int
	ConnQueue        int // responses buffered per client connection before it is dropped as too slow
	MaxInflight      int // requests in flight per client connection
	MaxConns         int
	HandshakeTimeout time.Duration
	IdleTimeout      time.Duration // client connections with no traffic for this long are closed (0 disables)
	WriteTimeout     time.Duration
}

func (c *Config) defaults() {
	if c.TickInterval <= 0 {
		c.TickInterval = 50 * time.Millisecond
	}
	if c.MaxFrame <= 0 {
		c.MaxFrame = wire.DefaultMaxFrame
	}
	if c.ConnQueue <= 0 {
		c.ConnQueue = 1024
	}
	if c.MaxInflight <= 0 {
		c.MaxInflight = 512
	}
	if c.MaxConns <= 0 {
		c.MaxConns = 10000
	}
	if c.HandshakeTimeout <= 0 {
		c.HandshakeTimeout = 5 * time.Second
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 30 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(discard{}, nil))
	}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

// Node is a running broker service.
type Node struct {
	cfg    Config
	log    *slog.Logger
	broker *cluster.Broker
	ln     net.Listener
	addr   string

	q       chan func()
	stopCh  chan struct{}
	loopEnd chan struct{}
	wg      sync.WaitGroup

	mu      sync.Mutex
	conns   map[*clientConn]struct{}
	peerIn  map[net.Conn]struct{}
	closing atomic.Bool
	peers   map[int32]*peerLink

	httpSrv *httpServer

	maint chan struct{}
	stats nodeStats
}

type nodeStats struct {
	conns        atomic.Int64
	accepted     atomic.Uint64
	authFailures atomic.Uint64
	slowClosed   atomic.Uint64
	requests     [32]atomic.Uint64
	forbidden    atomic.Uint64
	bytesIn      atomic.Uint64
	bytesOut     atomic.Uint64
	peerDropped  atomic.Uint64
	peerSent     atomic.Uint64
	peerRecv     atomic.Uint64
	loopMaxMs    atomic.Int64
}

// Start opens the broker's state, binds the listeners and starts serving.
func Start(cfg Config) (*Node, error) {
	cfg.defaults()
	if cfg.Auth == nil && !cfg.AllowAnonymous {
		return nil, errors.New("node: refusing to start without authentication; configure an auth file or enable anonymous mode explicitly")
	}
	if cfg.Auth == nil && len(cfg.Peers) > 1 {
		return nil, errors.New("node: a multi-broker cluster needs an auth configuration with a cluster key so that brokers can authenticate each other")
	}
	if cfg.FS == nil {
		cfg.FS = vfs.OS{}
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return nil, err
	}
	if cfg.TLS != nil {
		ln = tls.NewListener(ln, cfg.TLS)
	}
	n := &Node{cfg: cfg, log: cfg.Logger, ln: ln, q: make(chan func(), 8192), stopCh: make(chan struct{}), loopEnd: make(chan struct{}),
		conns: map[*clientConn]struct{}{}, peerIn: map[net.Conn]struct{}{}, peers: map[int32]*peerLink{}, maint: make(chan struct{}, 1)}
	n.addr = ln.Addr().String()
	peers := map[int32]string{}
	for id, a := range cfg.Peers {
		peers[id] = a
	}
	if cfg.Advertise != "" {
		peers[cfg.ID] = cfg.Advertise
	} else if _, ok := peers[cfg.ID]; !ok {
		peers[cfg.ID] = n.addr
	}
	bc := cfg.Broker
	bc.ID, bc.Peers, bc.Dir, bc.FS = cfg.ID, peers, cfg.DataDir, cfg.FS
	bc.Now = func() int64 { return time.Now().UnixMilli() }
	bc.Send = n.sendPeer
	bc.Async = n.async
	bc.Log = cfg.Logger
	bc.TickMsHint = cfg.TickInterval.Milliseconds()
	bc.Seed = time.Now().UnixNano()
	b, err := cluster.NewBroker(bc)
	if err != nil {
		ln.Close()
		return nil, fmt.Errorf("opening broker state in %s: %w", cfg.DataDir, err)
	}
	n.broker = b
	for id, a := range peers {
		if id != cfg.ID {
			pl := newPeerLink(n, id, a)
			n.peers[id] = pl
			n.wg.Add(1)
			go pl.run()
		}
	}
	n.wg.Add(2)
	go n.loop()
	go n.acceptLoop()
	if cfg.HTTPAddr != "" {
		h, err := startHTTP(n, cfg.HTTPAddr)
		if err != nil {
			n.Stop(context.Background())
			return nil, err
		}
		n.httpSrv = h
	}
	n.log.Info("broker started", "id", cfg.ID, "listen", n.addr, "peers", len(peers), "tls", cfg.TLS != nil, "auth", cfg.Auth != nil)
	return n, nil
}

// Addr is the bound listen address.
func (n *Node) Addr() string { return n.addr }

// HTTPAddr is the bound health and metrics address, or "".
func (n *Node) HTTPAddr() string {
	if n.httpSrv == nil {
		return ""
	}
	return n.httpSrv.addr
}

// ID is the broker id.
func (n *Node) ID() int32 { return n.cfg.ID }

// async runs background maintenance off the event loop, one task at a time.
func (n *Node) async(f func()) {
	go func() {
		select {
		case n.maint <- struct{}{}:
		case <-n.stopCh:
			return
		}
		defer func() { <-n.maint }()
		f()
	}()
}

// post queues work for the event loop. It reports false when the node is stopping.
func (n *Node) post(f func()) bool {
	select {
	case n.q <- f:
		return true
	case <-n.stopCh:
		return false
	}
}

// tryPost queues work without blocking and reports whether it was accepted.
func (n *Node) tryPost(f func()) bool {
	select {
	case n.q <- f:
		return true
	default:
		return false
	}
}

// Do runs f on the event loop and waits for it. It returns false if the node
// stopped first or the context ended.
func (n *Node) Do(ctx context.Context, f func(b *cluster.Broker)) bool {
	done := make(chan struct{})
	if !n.post(func() { f(n.broker); close(done) }) {
		return false
	}
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	case <-n.loopEnd:
		return false
	}
}

func (n *Node) loop() {
	defer n.wg.Done()
	defer close(n.loopEnd)
	tk := time.NewTicker(n.cfg.TickInterval)
	defer tk.Stop()
	for {
		select {
		case f := <-n.q:
			start := time.Now()
			f()
			for i := 0; i < 256; i++ {
				select {
				case g := <-n.q:
					g()
					continue
				default:
				}
				break
			}
			n.broker.Flush()
			if ms := time.Since(start).Milliseconds(); ms > n.stats.loopMaxMs.Load() {
				n.stats.loopMaxMs.Store(ms)
			}
		case <-tk.C:
			n.broker.Tick()
			n.broker.Flush()
		case <-n.stopCh:
			return
		}
	}
}

// Stop shuts the node down gracefully: leadership is handed to another replica
// where possible, listeners and connections close, and the broker syncs and
// closes its files. It is safe to call more than once.
func (n *Node) Stop(ctx context.Context) {
	if !n.closing.CompareAndSwap(false, true) {
		return
	}
	n.log.Info("broker stopping", "id", n.cfg.ID)
	// Hand over leadership first, while the loop and peer links still run.
	n.Do(ctx, func(b *cluster.Broker) { b.PrepareShutdown() })
	select {
	case <-time.After(150 * time.Millisecond):
	case <-ctx.Done():
	}
	n.ln.Close()
	if n.httpSrv != nil {
		n.httpSrv.stop()
	}
	n.mu.Lock()
	for c := range n.conns {
		c.close()
	}
	for c := range n.peerIn {
		c.Close()
	}
	n.mu.Unlock()
	close(n.stopCh)
	<-n.loopEnd
	n.wg.Wait()
	n.broker.Close()
	n.log.Info("broker stopped", "id", n.cfg.ID)
}

func (n *Node) acceptLoop() {
	defer n.wg.Done()
	for {
		c, err := n.ln.Accept()
		if err != nil {
			if n.closing.Load() {
				return
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if n.stats.conns.Load() >= int64(n.cfg.MaxConns) {
			c.Close()
			continue
		}
		n.stats.accepted.Add(1)
		n.wg.Add(1)
		go n.serveConn(c)
	}
}
