// Package sim runs whole broker clusters inside one deterministic process: a
// virtual clock, a simulated network, an in-memory crash-faulting filesystem per
// broker, scripted and randomised faults, simulated clients and global invariant
// checkers. The broker code under test is the production code.
package sim

import (
	"math/rand"
	"path"

	"streamforge/internal/cluster"
	"streamforge/internal/simnet"
	"streamforge/internal/vfs"
)

// Node is one simulated broker machine.
type Node struct {
	ID    int32
	FS    *vfs.Mem
	B     *cluster.Broker
	Alive bool
	// Skew is added to the virtual clock the broker sees (clock skew faults).
	Skew int64
	gen  int
}

// Cluster is a set of simulated brokers sharing a network.
type Cluster struct {
	Net    *simnet.Net
	Nodes  map[int32]*Node
	IDs    []int32
	Tmpl   cluster.Config
	TickMs int64
	Rng    *rand.Rand
	Seed   int64

	// ClientDrop is the probability that a client request or reply is lost.
	ClientDrop float64
	ClientLat  int64
	Restarts   int
	Kills      int
}

// NewCluster creates n brokers (ids 1..n), all started.
func NewCluster(seed int64, n int, tmpl cluster.Config) *Cluster {
	c := &Cluster{Net: simnet.New(seed), Nodes: map[int32]*Node{}, Tmpl: tmpl, TickMs: 50, Seed: seed,
		Rng: rand.New(rand.NewSource(seed ^ 0x51c0de)), ClientLat: 2}
	peers := map[int32]string{}
	for i := 1; i <= n; i++ {
		peers[int32(i)] = "sim:" + string(rune('0'+i))
		c.IDs = append(c.IDs, int32(i))
	}
	c.Tmpl.Peers = peers
	for _, id := range c.IDs {
		fs := vfs.NewMem(seed + int64(id))
		fs.TornGarble = 0.3
		node := &Node{ID: id, FS: fs}
		c.Nodes[id] = node
		id := id
		c.Net.Register(id, func(from simnet.NodeID, p []byte) {
			nd := c.Nodes[id]
			if nd.Alive {
				nd.B.HandlePeer(from, p)
				nd.B.Flush()
			}
		})
		c.start(node)
	}
	return c
}

func (c *Cluster) start(nd *Node) {
	cfg := c.Tmpl
	cfg.ID = nd.ID
	cfg.FS = nd.FS
	cfg.Dir = path.Join("data", "b"+string(rune('0'+nd.ID)))
	cfg.Now = func() int64 { return c.Net.Now() + nd.Skew }
	cfg.Seed = c.Seed
	cfg.TickMsHint = c.TickMs
	nd.gen++
	gen := nd.gen
	cfg.Send = func(to int32, p []byte) {
		if nd.Alive && nd.gen == gen {
			c.Net.Send(nd.ID, to, p)
		}
	}
	b, err := cluster.NewBroker(cfg)
	if err != nil {
		panic("sim: broker start failed: " + err.Error())
	}
	nd.B, nd.Alive = b, true
	c.Net.SetDown(nd.ID, false)
	var tick func()
	tick = func() {
		if !nd.Alive || nd.gen != gen {
			return
		}
		b.Tick()
		b.Flush()
		c.Net.After(c.TickMs, tick)
	}
	c.Net.After(int64(c.Rng.Intn(int(c.TickMs))), tick)
}

// Incarnation counts how many times the broker has been started.
func (n *Node) Incarnation() int { return n.gen }

// Kill simulates power loss on a broker: unsynced file data is lost or torn.
func (c *Cluster) Kill(id int32) {
	nd := c.Nodes[id]
	if !nd.Alive {
		return
	}
	nd.Alive = false
	c.Net.SetDown(id, true)
	nd.FS.Crash()
	c.Kills++
}

// Restart boots a killed broker from its disk.
func (c *Cluster) Restart(id int32) {
	nd := c.Nodes[id]
	if nd.Alive {
		return
	}
	c.start(nd)
	c.Restarts++
}

// AliveIDs lists running brokers.
func (c *Cluster) AliveIDs() []int32 {
	var out []int32
	for _, id := range c.IDs {
		if c.Nodes[id].Alive {
			out = append(out, id)
		}
	}
	return out
}

// Run advances virtual time by ms.
func (c *Cluster) Run(ms int64) { c.Net.RunFor(ms) }

// Controller returns the live broker that is the ready metadata leader.
func (c *Cluster) Controller() *Node {
	for _, id := range c.IDs {
		nd := c.Nodes[id]
		if nd.Alive && nd.B.Status().MetaReady {
			return nd
		}
	}
	return nil
}

// RPC delivers a client request to a broker after the client latency and lets
// the handler reply through reply(). Requests to dead brokers vanish, and both
// directions may be dropped according to ClientDrop.
func (c *Cluster) RPC(to int32, fn func(b *cluster.Broker, reply func(func()))) {
	if c.Rng.Float64() < c.ClientDrop {
		return
	}
	c.Net.After(c.ClientLat+int64(c.Rng.Intn(3)), func() {
		nd := c.Nodes[to]
		if nd == nil || !nd.Alive {
			return
		}
		fn(nd.B, func(f func()) {
			if c.Rng.Float64() < c.ClientDrop {
				return
			}
			c.Net.After(c.ClientLat+int64(c.Rng.Intn(3)), f)
		})
		nd.B.Flush()
	})
}

// CreateTopicSync creates a topic by retrying through the controller; it runs
// the simulation until the topic is visible everywhere or the budget ends.
func (c *Cluster) CreateTopicSync(name string, cfg cluster.TopicConfig, budgetMs int64) bool {
	deadline := c.Net.Now() + budgetMs
	for c.Net.Now() < deadline {
		if ctl := c.Controller(); ctl != nil {
			done, ok := false, false
			c.RPC(ctl.ID, func(b *cluster.Broker, reply func(func())) {
				b.CreateTopic(name, cfg, func(r cluster.CreateTopicResp) {
					reply(func() { done = true; ok = r.Err == cluster.ErrNone || r.Err == cluster.ErrTopicExists })
				})
			})
			for i := 0; i < 40 && !done; i++ {
				c.Run(25)
			}
			if done && ok {
				return true
			}
		}
		c.Run(200)
	}
	return false
}

// WaitLeaders runs until every partition of the topic has a ready leader.
func (c *Cluster) WaitLeaders(topic string, budgetMs int64) bool {
	deadline := c.Net.Now() + budgetMs
	for c.Net.Now() < deadline {
		c.Run(100)
		ok := true
		ctl := c.Controller()
		if ctl == nil {
			continue
		}
		t := ctl.B.MetaState().Topics[topic]
		if t == nil {
			continue
		}
		for i := range t.Parts {
			if c.PartitionLeader(topic, int32(i)) == nil {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// PartitionLeader returns the node whose replica of tp is the serving leader.
func (c *Cluster) PartitionLeader(topic string, part int32) *Node {
	var best *Node
	var bestTerm uint64
	for _, id := range c.IDs {
		nd := c.Nodes[id]
		if !nd.Alive {
			continue
		}
		p := nd.B.Partition(cluster.TP{Topic: topic, Partition: part})
		if p == nil || p.Node() == nil || p.Degraded() {
			continue
		}
		st := p.Status()
		if st.Role == 3 && st.Term >= bestTerm { // raft.Leader
			if resp := nd.B.ListOffsets(topic, part, cluster.OffsetLatest); resp.Err == cluster.ErrNone {
				best, bestTerm = nd, st.Term
			}
		}
	}
	return best
}

// Do delivers a client call to broker `to` and advances virtual time until the
// handler signals completion through done, or budgetMs passes. It reports
// whether the call completed. The handler captures its result in a closure.
func (c *Cluster) Do(to int32, budgetMs int64, fn func(b *cluster.Broker, done func())) bool {
	finished := false
	c.RPC(to, func(b *cluster.Broker, reply func(func())) {
		fn(b, func() { reply(func() { finished = true }) })
	})
	for t := int64(0); t < budgetMs && !finished; t += 5 {
		c.Run(5)
	}
	return finished
}

// ControllerID returns the id of the ready controller or 0.
func (c *Cluster) ControllerID() int32 {
	if nd := c.Controller(); nd != nil {
		return nd.ID
	}
	return 0
}

// RunUntil advances time in 20 ms steps until cond holds or budgetMs passes.
func (c *Cluster) RunUntil(budgetMs int64, cond func() bool) bool {
	for t := int64(0); t < budgetMs; t += 20 {
		if cond() {
			return true
		}
		c.Run(20)
	}
	return cond()
}
