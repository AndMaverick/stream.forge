package cluster

import (
	"streamforge/internal/raft"
	"streamforge/internal/seglog"
)

// RaftView exposes a replication group for invariant checkers and diagnostics.
// The returned objects must be treated as read-only.
type RaftView struct {
	Group   string
	TP      TP
	IsMeta  bool
	Node    *raft.Node
	Storage *raft.Storage
}

// RaftGroups lists the replication groups this broker currently runs.
func (b *Broker) RaftGroups() []RaftView {
	var out []RaftView
	if b.meta.node != nil {
		out = append(out, RaftView{Group: "meta", IsMeta: true, Node: b.meta.node, Storage: b.meta.st})
	}
	for _, tp := range b.order {
		if p := b.parts[tp]; p.node != nil {
			out = append(out, RaftView{Group: p.name, TP: tp, Node: p.node, Storage: p.st})
		}
	}
	return out
}

// Log returns the replica's data log (nil while offline).
func (p *Partition) Log() *seglog.Log { return p.log }

// Degraded reports whether the replica's data log is behind its replication
// snapshot and is therefore excluded from serving.
func (p *Partition) Degraded() bool { return p.degraded }

// Offline reports whether the replica is stopped after a failure.
func (p *Partition) Offline() bool { return p.offline }

// Node returns the replica's raft node (nil while offline).
func (p *Partition) Node() *raft.Node { return p.node }
