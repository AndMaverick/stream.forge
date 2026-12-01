// Package raft implements the Raft consensus algorithm as a deterministic,
// single-threaded state machine.
//
// The Node never touches the network, the clock or the disk directly. The
// caller drives it with Tick (logical time), Step (inbound messages) and
// Propose, and collects work with Ready (outbound messages and newly committed
// entries). Persistence goes through Storage, a write-ahead log on a vfs.FS.
//
// Implemented: leader election with randomised timeouts, pre-vote, check-quorum
// leader lease, log replication with conflict backtracking, commit only of
// current-term entries, single-server membership changes (voters and learners),
// leader transfer, and log compaction with chunked snapshot transfer. See
// docs/adr/0002-raft-per-partition.md for the assumptions and the safety
// argument, and internal/sim for the checked invariants.
package raft

import (
	"errors"
	"fmt"

	"streamforge/internal/codec"
)

// ID identifies a node (a broker id).
type ID = int32

// EntryType classifies log entries.
type EntryType uint8

const (
	EntryNormal EntryType = iota
	EntryNoop
	EntryConfChange
)

// Entry is one replicated log entry. Indexes start at 1.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// ConfChangeType is a single-server membership change.
type ConfChangeType uint8

const (
	AddLearner ConfChangeType = iota + 1
	AddVoter                  // promotes a learner or adds a voter directly
	RemoveNode
)

// ConfChange is the payload of an EntryConfChange entry.
//
// The leader stamps every entry with the complete resulting configuration
// (Full, Members). A replica that replays the log therefore derives the right
// configuration even when it did not know the group's bootstrap configuration,
// which lives only in the snapshot record at index 0 of the founders' logs.
type ConfChange struct {
	Type    ConfChangeType
	Node    ID
	Full    bool
	Members Membership
}

func (c ConfChange) Marshal() []byte {
	w := codec.Writer{}
	w.U8(uint8(c.Type))
	w.I32(c.Node)
	w.Bool(c.Full)
	if c.Full {
		c.Members.write(&w)
	}
	return w.Buf
}

func UnmarshalConfChange(b []byte) (ConfChange, error) {
	r := codec.NewReader(b)
	c := ConfChange{Type: ConfChangeType(r.U8()), Node: r.I32(), Full: r.Bool()}
	if c.Full {
		c.Members = readMembership(r)
	}
	if err := r.Done(); err != nil {
		return c, err
	}
	if c.Type < AddLearner || c.Type > RemoveNode {
		return c, fmt.Errorf("raft: bad conf change type %d", c.Type)
	}
	return c, nil
}

// Membership is a cluster configuration. Both slices are sorted.
type Membership struct {
	Voters   []ID
	Learners []ID
}

func (m Membership) isVoter(id ID) bool   { return contains(m.Voters, id) }
func (m Membership) isLearner(id ID) bool { return contains(m.Learners, id) }

// IsMember reports whether id is a voter or learner.
func (m Membership) IsMember(id ID) bool { return m.isVoter(id) || m.isLearner(id) }

func contains(s []ID, id ID) bool {
	for _, x := range s {
		if x == id {
			return true
		}
	}
	return false
}

func insertSorted(s []ID, id ID) []ID {
	if contains(s, id) {
		return s
	}
	out := append(append([]ID(nil), s...), id)
	for i := len(out) - 1; i > 0 && out[i] < out[i-1]; i-- {
		out[i], out[i-1] = out[i-1], out[i]
	}
	return out
}

func removeID(s []ID, id ID) []ID {
	out := make([]ID, 0, len(s))
	for _, x := range s {
		if x != id {
			out = append(out, x)
		}
	}
	return out
}

// Next returns the membership in effect after cc was appended: the full
// configuration the leader stamped on it, or the delta applied to m.
func (m Membership) Next(cc ConfChange) Membership {
	if cc.Full {
		return Membership{Voters: append([]ID(nil), cc.Members.Voters...), Learners: append([]ID(nil), cc.Members.Learners...)}
	}
	return m.Apply(cc)
}

// Apply returns the membership after the delta cc.
func (m Membership) Apply(cc ConfChange) Membership {
	switch cc.Type {
	case AddLearner:
		if m.isVoter(cc.Node) {
			return m
		}
		return Membership{Voters: m.Voters, Learners: insertSorted(m.Learners, cc.Node)}
	case AddVoter:
		return Membership{Voters: insertSorted(m.Voters, cc.Node), Learners: removeID(m.Learners, cc.Node)}
	case RemoveNode:
		return Membership{Voters: removeID(m.Voters, cc.Node), Learners: removeID(m.Learners, cc.Node)}
	}
	return m
}

func (m Membership) write(w *codec.Writer) {
	w.U32(uint32(len(m.Voters)))
	for _, v := range m.Voters {
		w.I32(v)
	}
	w.U32(uint32(len(m.Learners)))
	for _, v := range m.Learners {
		w.I32(v)
	}
}

func readMembership(r *codec.Reader) Membership {
	var m Membership
	for i, n := 0, r.Count(4); i < n; i++ {
		m.Voters = append(m.Voters, r.I32())
	}
	for i, n := 0, r.Count(4); i < n; i++ {
		m.Learners = append(m.Learners, r.I32())
	}
	return m
}

// SnapshotMeta describes the point to which the log has been compacted.
type SnapshotMeta struct {
	Index, Term uint64
	Members     Membership
}

// MsgType enumerates the replication messages.
type MsgType uint8

const (
	MsgPreVote MsgType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgSnap
	MsgSnapResp
	MsgTimeoutNow
)

func (t MsgType) String() string {
	names := [...]string{"?", "PreVote", "PreVoteResp", "Vote", "VoteResp", "App", "AppResp", "Snap", "SnapResp", "TimeoutNow"}
	if int(t) < len(names) {
		return names[t]
	}
	return fmt.Sprintf("msg(%d)", t)
}

// Message is a replication protocol message. Field use depends on Type.
type Message struct {
	Type     MsgType
	From, To ID
	Term     uint64

	// Vote and PreVote: the candidate's last log position.
	// App: PrevIndex/PrevTerm identify the entry preceding Entries.
	// AppResp: PrevIndex echoes the request.
	Index, LogTerm uint64
	Entries        []Entry
	Commit         uint64

	// Responses.
	Reject bool
	// Force marks a vote request caused by a leader transfer, which bypasses
	// the leader lease check.
	Force bool
	// AppResp: on success Match is the last index known to match the leader;
	// on rejection Hint is the follower's suggestion for the next probe.
	Match, Hint uint64

	// Snapshot transfer.
	Snap   SnapshotMeta
	Data   []byte
	First  bool
	Done   bool
	Cursor []byte
}

// Marshal serialises the message.
func (m *Message) Marshal() []byte {
	w := codec.Writer{Buf: make([]byte, 0, 64)}
	w.U8(uint8(m.Type))
	w.I32(m.From)
	w.I32(m.To)
	w.U64(m.Term)
	w.U64(m.Index)
	w.U64(m.LogTerm)
	w.U64(m.Commit)
	w.Bool(m.Reject)
	w.Bool(m.Force)
	w.U64(m.Match)
	w.U64(m.Hint)
	w.U32(uint32(len(m.Entries)))
	for _, e := range m.Entries {
		w.U64(e.Index)
		w.U64(e.Term)
		w.U8(uint8(e.Type))
		w.Bytes(e.Data)
	}
	if m.Type == MsgSnap || m.Type == MsgSnapResp {
		w.U64(m.Snap.Index)
		w.U64(m.Snap.Term)
		m.Snap.Members.write(&w)
		w.Bytes(m.Data)
		w.Bool(m.First)
		w.Bool(m.Done)
		w.Bytes(m.Cursor)
	}
	return w.Buf
}

// UnmarshalMessage parses a message produced by Marshal.
func UnmarshalMessage(b []byte) (Message, error) {
	r := codec.NewReader(b)
	var m Message
	m.Type = MsgType(r.U8())
	m.From = r.I32()
	m.To = r.I32()
	m.Term = r.U64()
	m.Index = r.U64()
	m.LogTerm = r.U64()
	m.Commit = r.U64()
	m.Reject = r.Bool()
	m.Force = r.Bool()
	m.Match = r.U64()
	m.Hint = r.U64()
	for i, n := 0, r.Count(21); i < n; i++ {
		e := Entry{Index: r.U64(), Term: r.U64(), Type: EntryType(r.U8()), Data: r.Bytes()}
		m.Entries = append(m.Entries, e)
	}
	if m.Type == MsgSnap || m.Type == MsgSnapResp {
		m.Snap.Index = r.U64()
		m.Snap.Term = r.U64()
		m.Snap.Members = readMembership(r)
		m.Data = r.Bytes()
		m.First = r.Bool()
		m.Done = r.Bool()
		m.Cursor = r.Bytes()
	}
	if err := r.Done(); err != nil {
		return Message{}, err
	}
	if m.Type < MsgPreVote || m.Type > MsgTimeoutNow {
		return Message{}, fmt.Errorf("raft: unknown message type %d", m.Type)
	}
	return m, nil
}

// SnapshotHooks connects snapshot transfer to the state machine. Raft treats the
// data and cursors as opaque.
type SnapshotHooks interface {
	// SnapshotChunk runs on the leader. cursor is what the follower last returned
	// from InstallChunk. It returns the next chunk and whether it is the last.
	SnapshotChunk(meta SnapshotMeta, cursor []byte) (data []byte, done bool, err error)
	// InstallChunk runs on the follower. first is true for the opening message
	// (data empty); the returned cursor tells the leader where to resume. When
	// done is true the state machine must have absorbed everything.
	InstallChunk(meta SnapshotMeta, data []byte, first, done bool) (cursor []byte, err error)
}

// Role is the node's current role.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

var (
	ErrNotLeader       = errors.New("raft: not leader")
	ErrProposalDropped = errors.New("raft: proposal dropped")
	ErrConfPending     = errors.New("raft: a configuration change is already in flight")
	ErrCompacted       = errors.New("raft: index is compacted")
)
