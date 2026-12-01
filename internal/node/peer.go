package node

import (
	"bufio"
	"crypto/tls"
	"net"
	"sync/atomic"
	"time"

	"streamforge/internal/wire"
)

// peerLink is the outbound connection to one other broker. Replication
// messages are best effort: when the link is down or its queue is full the
// message is dropped, which Raft tolerates by retransmitting.
type peerLink struct {
	n    *Node
	id   int32
	addr string
	ch   chan []byte
	up   atomic.Bool
}

func newPeerLink(n *Node, id int32, addr string) *peerLink {
	return &peerLink{n: n, id: id, addr: addr, ch: make(chan []byte, 4096)}
}

// sendPeer is the broker's transport function; it runs on the event loop.
func (n *Node) sendPeer(to int32, payload []byte) {
	pl := n.peers[to]
	if pl == nil || !pl.up.Load() {
		n.stats.peerDropped.Add(1)
		return
	}
	select {
	case pl.ch <- payload:
		n.stats.peerSent.Add(1)
	default:
		n.stats.peerDropped.Add(1)
	}
}

func (pl *peerLink) dial() (net.Conn, *bufio.Reader, error) {
	d := net.Dialer{Timeout: 2 * time.Second}
	var c net.Conn
	var err error
	if pl.n.cfg.PeerTLS != nil {
		c, err = tls.DialWithDialer(&d, "tcp", pl.addr, pl.n.cfg.PeerTLS)
	} else {
		c, err = d.Dial("tcp", pl.addr)
	}
	if err != nil {
		return nil, nil, err
	}
	br := bufio.NewReader(c)
	key := ""
	if pl.n.cfg.Auth != nil {
		key = pl.n.cfg.Auth.ClusterKey
	}
	if _, err := wire.ClientHandshake(c, br, wire.KindPeer, "", key, pl.n.cfg.ID, pl.n.cfg.HandshakeTimeout); err != nil {
		c.Close()
		return nil, nil, err
	}
	return c, br, nil
}

func (pl *peerLink) run() {
	defer pl.n.wg.Done()
	backoff := 50 * time.Millisecond
	for {
		select {
		case <-pl.n.stopCh:
			return
		default:
		}
		c, br, err := pl.dial()
		if err != nil {
			select {
			case <-pl.n.stopCh:
				return
			case <-time.After(backoff):
			}
			if backoff < 2*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = 50 * time.Millisecond
		// A peer link is send-only; anything the other side writes is ignored.
		_ = br
		pl.up.Store(true)
		pl.pump(c)
		pl.up.Store(false)
		c.Close()
		// Discard what queued up while the link was failing.
		for len(pl.ch) > 0 {
			<-pl.ch
		}
	}
}

func (pl *peerLink) pump(c net.Conn) {
	dead := make(chan struct{})
	go func() {
		// Detect the remote closing the connection.
		buf := make([]byte, 1)
		c.Read(buf)
		close(dead)
	}()
	for {
		select {
		case p := <-pl.ch:
			c.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := wire.WriteFrame(c, p); err != nil {
				return
			}
		case <-dead:
			return
		case <-pl.n.stopCh:
			return
		}
	}
}

// servePeer reads replication messages from another broker.
func (n *Node) servePeer(c net.Conn, br *bufio.Reader, sess wire.Session) {
	n.mu.Lock()
	if n.closing.Load() {
		n.mu.Unlock()
		c.Close()
		return
	}
	n.peerIn[c] = struct{}{}
	n.mu.Unlock()
	defer func() {
		c.Close()
		n.mu.Lock()
		delete(n.peerIn, c)
		n.mu.Unlock()
	}()
	if _, known := n.peers[sess.PeerID]; !known {
		n.log.Warn("peer connection from an unknown broker id", "id", sess.PeerID)
		return
	}
	for {
		frame, err := wire.ReadFrame(br, n.cfg.MaxFrame)
		if err != nil {
			return
		}
		n.stats.peerRecv.Add(1)
		from := sess.PeerID
		if !n.tryPost(func() { n.broker.HandlePeer(from, frame) }) {
			n.stats.peerDropped.Add(1)
		}
	}
}
