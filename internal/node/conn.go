package node

import (
	"bufio"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"streamforge/internal/cluster"
	"streamforge/internal/wire"
)

// serveConn runs the handshake and then the client or peer protocol.
func (n *Node) serveConn(c net.Conn) {
	defer n.wg.Done()
	br := bufio.NewReaderSize(c, 64<<10)
	sess, err := wire.ServerHandshake(c, br, n.cfg.Auth, n.cfg.ID, n.cfg.HandshakeTimeout)
	if err != nil {
		n.stats.authFailures.Add(1)
		n.log.Warn("handshake failed", "remote", c.RemoteAddr().String(), "err", err.Error())
		c.Close()
		return
	}
	if sess.Kind == wire.KindPeer {
		n.servePeer(c, br, sess)
		return
	}
	cc := &clientConn{n: n, c: c, user: sess.User, out: make(chan []byte, n.cfg.ConnQueue), inflight: make(chan struct{}, n.cfg.MaxInflight), done: make(chan struct{})}
	n.mu.Lock()
	if n.closing.Load() {
		n.mu.Unlock()
		c.Close()
		return
	}
	n.conns[cc] = struct{}{}
	n.mu.Unlock()
	n.stats.conns.Add(1)
	defer func() {
		cc.close()
		n.mu.Lock()
		delete(n.conns, cc)
		n.mu.Unlock()
		n.stats.conns.Add(-1)
	}()
	n.wg.Add(1)
	go cc.writeLoop()
	cc.readLoop(br)
}

type clientConn struct {
	n        *Node
	c        net.Conn
	user     string
	out      chan []byte
	inflight chan struct{}
	done     chan struct{}
	once     sync.Once
	dead     atomic.Bool
}

func (cc *clientConn) close() {
	cc.once.Do(func() {
		cc.dead.Store(true)
		close(cc.done)
		cc.c.Close()
	})
}

func (cc *clientConn) readLoop(br *bufio.Reader) {
	n := cc.n
	for {
		if n.cfg.IdleTimeout > 0 {
			cc.c.SetReadDeadline(time.Now().Add(n.cfg.IdleTimeout))
		}
		frame, err := wire.ReadFrame(br, n.cfg.MaxFrame)
		if err != nil {
			if !errors.Is(err, io.EOF) && !cc.dead.Load() && !n.closing.Load() {
				n.log.Debug("client connection closed", "user", cc.user, "err", err.Error())
			}
			return
		}
		n.stats.bytesIn.Add(uint64(len(frame)) + 4)
		api, corr, body, err := wire.DecodeRequest(frame)
		if err != nil || !wire.ValidAPI(api) {
			n.log.Warn("malformed request, closing connection", "user", cc.user)
			return
		}
		n.stats.requests[api].Add(1)
		select {
		case cc.inflight <- struct{}{}:
		case <-cc.done:
			return
		}
		if !n.post(func() { cc.handle(api, corr, body) }) {
			return
		}
	}
}

func (cc *clientConn) writeLoop() {
	defer cc.n.wg.Done()
	for {
		select {
		case p := <-cc.out:
			cc.c.SetWriteDeadline(time.Now().Add(cc.n.cfg.WriteTimeout))
			if err := wire.WriteFrame(cc.c, p); err != nil {
				cc.close()
				return
			}
			cc.n.stats.bytesOut.Add(uint64(len(p)) + 4)
		case <-cc.done:
			return
		}
	}
}

// reply queues a response from the event loop. It never blocks: a client that
// does not drain its responses is disconnected rather than allowed to stall
// the broker or accumulate unbounded memory.
func (cc *clientConn) reply(corr uint32, body []byte) {
	select {
	case <-cc.inflight:
	default:
	}
	if cc.dead.Load() {
		return
	}
	select {
	case cc.out <- wire.EncodeResponse(corr, body):
	default:
		cc.n.stats.slowClosed.Add(1)
		cc.n.log.Warn("closing slow client connection", "user", cc.user)
		cc.close()
	}
}

func (cc *clientConn) allowed(op wire.Op, resource string) bool {
	return cc.n.cfg.Auth.Allowed(cc.user, op, resource)
}

// handle runs on the event loop.
func (cc *clientConn) handle(api uint8, corr uint32, body []byte) {
	n := cc.n
	b := n.broker
	bad := func() {
		n.log.Warn("undecodable request body, closing connection", "api", wire.APIName(api), "user", cc.user)
		cc.close()
	}
	deny := func(resp []byte) {
		n.stats.forbidden.Add(1)
		cc.reply(corr, resp)
	}
	switch api {
	case wire.APIPing:
		cc.reply(corr, nil)
	case wire.APIProduce:
		q, err := wire.DecodeProduceReq(body)
		if err != nil {
			bad()
			return
		}
		if !cc.allowed(wire.OpProduce, q.Topic) {
			deny(wire.EncodeProduceResp(cluster.ProduceResp{Err: cluster.ErrForbidden, BaseOffset: -1, Leader: -1}))
			return
		}
		// The batch aliases the read buffer, which is not reused, so no copy is needed.
		b.Produce(q, func(r cluster.ProduceResp) { cc.reply(corr, wire.EncodeProduceResp(r)) })
	case wire.APIFetch:
		q, err := wire.DecodeFetchReq(body)
		if err != nil {
			bad()
			return
		}
		if !cc.allowed(wire.OpConsume, q.Topic) {
			deny(wire.EncodeFetchResp(cluster.FetchResp{Err: cluster.ErrForbidden}))
			return
		}
		b.Fetch(q, func(r cluster.FetchResp) { cc.reply(corr, wire.EncodeFetchResp(r)) })
	case wire.APIListOffsets:
		q, err := wire.DecodeListOffsetsReq(body)
		if err != nil {
			bad()
			return
		}
		if !cc.allowed(wire.OpConsume, q.Topic) {
			deny(wire.EncodeListOffsetsResp(cluster.ListOffsetsResp{Err: cluster.ErrForbidden}))
			return
		}
		cc.reply(corr, wire.EncodeListOffsetsResp(b.ListOffsets(q.Topic, q.Partition, q.Spec)))
	case wire.APIMetadata:
		names, err := wire.DecodeMetadataReq(body)
		if err != nil {
			bad()
			return
		}
		m := b.Metadata(names)
		// Hide topics the caller may neither read nor write.
		kept := m.Topics[:0]
		for _, t := range m.Topics {
			if cc.allowed(wire.OpConsume, t.Name) || cc.allowed(wire.OpProduce, t.Name) || cc.allowed(wire.OpAdmin, t.Name) {
				kept = append(kept, t)
			} else if len(names) > 0 {
				kept = append(kept, cluster.TopicInfo{Name: t.Name, Err: cluster.ErrForbidden})
			}
		}
		m.Topics = kept
		cc.reply(corr, wire.EncodeMetadataResp(m))
	case wire.APICreateTopic:
		q, err := wire.DecodeCreateTopicReq(body)
		if err != nil {
			bad()
			return
		}
		if !cc.allowed(wire.OpAdmin, q.Name) {
			deny(wire.EncodeCreateTopicResp(cluster.CreateTopicResp{Err: cluster.ErrForbidden}))
			return
		}
		b.CreateTopic(q.Name, q.Config, func(r cluster.CreateTopicResp) { cc.reply(corr, wire.EncodeCreateTopicResp(r)) })
	case wire.APIReassign:
		q, err := wire.DecodeReassignReq(body)
		if err != nil {
			bad()
			return
		}
		if !cc.allowed(wire.OpAdmin, q.Topic) {
			deny(wire.EncodeAdminResp(cluster.AdminResp{Err: cluster.ErrForbidden}))
			return
		}
		b.Reassign(q.Topic, q.Partition, q.Target, func(r cluster.AdminResp) { cc.reply(corr, wire.EncodeAdminResp(r)) })
	case wire.APIJoinGroup:
		q, err := wire.DecodeJoinGroupReq(body)
		if err != nil {
			bad()
			return
		}
		ok := cc.allowed(wire.OpGroup, q.Group)
		for _, t := range q.Topics {
			ok = ok && cc.allowed(wire.OpConsume, t)
		}
		if !ok {
			deny(wire.EncodeJoinGroupResp(cluster.JoinGroupResp{Err: cluster.ErrForbidden}))
			return
		}
		b.JoinGroup(q, func(r cluster.JoinGroupResp) { cc.reply(corr, wire.EncodeJoinGroupResp(r)) })
	case wire.APIHeartbeat:
		q, err := wire.DecodeGroupReq(body)
		if err != nil {
			bad()
			return
		}
		if !cc.allowed(wire.OpGroup, q.Group) {
			deny(wire.EncodeGroupResp(cluster.GroupResp{Err: cluster.ErrForbidden}))
			return
		}
		cc.reply(corr, wire.EncodeGroupResp(b.Heartbeat(q.Group, q.Member, q.Generation)))
	case wire.APILeaveGroup:
		q, err := wire.DecodeGroupReq(body)
		if err != nil {
			bad()
			return
		}
		if !cc.allowed(wire.OpGroup, q.Group) {
			deny(wire.EncodeGroupResp(cluster.GroupResp{Err: cluster.ErrForbidden}))
			return
		}
		b.LeaveGroup(q.Group, q.Member, func(r cluster.GroupResp) { cc.reply(corr, wire.EncodeGroupResp(r)) })
	case wire.APICommit:
		q, err := wire.DecodeCommitReq(body)
		if err != nil {
			bad()
			return
		}
		ok := cc.allowed(wire.OpGroup, q.Group)
		for tp := range q.Offsets {
			ok = ok && cc.allowed(wire.OpConsume, tp.Topic)
		}
		if !ok {
			deny(wire.EncodeGroupResp(cluster.GroupResp{Err: cluster.ErrForbidden}))
			return
		}
		b.CommitOffsets(q, func(r cluster.GroupResp) { cc.reply(corr, wire.EncodeGroupResp(r)) })
	case wire.APIFetchOffsets:
		q, err := wire.DecodeFetchOffsetsReq(body)
		if err != nil {
			bad()
			return
		}
		ok := cc.allowed(wire.OpGroup, q.Group)
		for _, tp := range q.Partitions {
			ok = ok && cc.allowed(wire.OpConsume, tp.Topic)
		}
		if !ok {
			deny(wire.EncodeFetchOffsetsResp(cluster.FetchOffsetsResp{Err: cluster.ErrForbidden}))
			return
		}
		cc.reply(corr, wire.EncodeFetchOffsetsResp(b.FetchOffsets(q.Group, q.Partitions)))
	case wire.APIAllocPID:
		if !cc.allowed(wire.OpProduce, "*") && !cc.anyProduce() {
			deny(wire.EncodePIDResp(cluster.PIDResp{Err: cluster.ErrForbidden}))
			return
		}
		b.AllocProducerID(func(r cluster.PIDResp) { cc.reply(corr, wire.EncodePIDResp(r)) })
	case wire.APIStatus:
		if !cc.allowed(wire.OpAdmin, "*") {
			deny(wire.EncodeStatusResp(wire.StatusInfo{}))
			return
		}
		cc.reply(corr, wire.EncodeStatusResp(statusInfo(b)))
	}
}

// anyProduce reports whether the user may produce to at least one topic; the
// producer id request is not tied to a topic.
func (cc *clientConn) anyProduce() bool {
	a := cc.n.cfg.Auth
	if a == nil {
		return true
	}
	for _, u := range a.Users {
		if u.Name != cc.user {
			continue
		}
		if u.Admin {
			return true
		}
		for _, r := range u.Rules {
			for _, op := range r.Allow {
				if op == "produce" {
					return true
				}
			}
		}
	}
	return false
}

func statusInfo(b *cluster.Broker) wire.StatusInfo {
	st := b.Status()
	out := wire.StatusInfo{ID: st.ID, Controller: st.Controller, MetaReady: st.MetaReady, MetaTerm: st.MetaTerm, MetaApplied: st.MetaApplied,
		Topics: int32(st.Topics), Groups: int32(st.Groups), PendingBytes: st.PendingBytes, PeakPending: st.PeakPending, Counters: st.Counters}
	for _, p := range st.Partitions {
		out.Partitions = append(out.Partitions, wire.PartitionState{TP: p.TP, Role: p.Role.String(), Term: p.Term, Lead: p.Lead, Commit: p.Commit,
			Applied: p.Applied, LogStart: p.LogStart, LogEnd: p.LogEnd, LogBytes: p.LogBytes, Segments: int32(p.Segments), Degraded: p.Degraded,
			Offline: p.Offline, Voters: p.Members.Voters, Learners: p.Members.Learners})
	}
	return out
}
