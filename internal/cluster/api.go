// Package cluster is the broker core: replicated metadata, partition replicas,
// consumer groups and the request handlers behind the wire protocol.
//
// A Broker is a single-threaded state machine. Its owner calls Tick, HandlePeer
// and the request methods from one goroutine (the node event loop in
// production, the virtual scheduler in the simulator). Request methods are
// asynchronous: the supplied callback runs on that same goroutine.
package cluster

import (
	"fmt"
	"regexp"
)

// ErrCode is a protocol error code.
type ErrCode uint16

const (
	ErrNone ErrCode = iota
	ErrUnknownTopic
	ErrUnknownPartition
	ErrNotLeader
	ErrNotController
	ErrOffsetOutOfRange
	ErrOverloaded
	ErrInvalidRequest
	ErrIllegalGeneration
	ErrUnknownMember
	ErrNotAssigned
	ErrOutOfOrderSequence
	ErrCorrupt
	ErrStorage
	ErrTimeout
	ErrTopicExists
	ErrInvalidReplication
	ErrShuttingDown
	ErrMessageTooLarge
	ErrThrottled
	ErrProposalLost
	ErrUnavailable
	ErrAuth
	ErrForbidden
	ErrInProgress
)

var errNames = [...]string{"none", "unknown_topic", "unknown_partition", "not_leader", "not_controller",
	"offset_out_of_range", "overloaded", "invalid_request", "illegal_generation", "unknown_member",
	"not_assigned", "out_of_order_sequence", "corrupt", "storage", "timeout", "topic_exists",
	"invalid_replication", "shutting_down", "message_too_large", "throttled", "proposal_lost",
	"unavailable", "auth", "forbidden", "in_progress"}

func (c ErrCode) String() string {
	if int(c) < len(errNames) {
		return errNames[c]
	}
	return fmt.Sprintf("err(%d)", uint16(c))
}

// Error makes an ErrCode usable as a Go error.
func (c ErrCode) Error() string { return c.String() }

// Retriable reports whether a client may retry the same request.
func (c ErrCode) Retriable() bool {
	switch c {
	case ErrNotLeader, ErrNotController, ErrOverloaded, ErrTimeout, ErrThrottled, ErrProposalLost, ErrUnavailable, ErrShuttingDown, ErrStorage:
		return true
	}
	return false
}

// TP identifies a topic partition.
type TP struct {
	Topic     string
	Partition int32
}

func (t TP) String() string { return fmt.Sprintf("%s/%d", t.Topic, t.Partition) }

var topicNameRE = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)

// ValidTopicName reports whether name is an acceptable topic name.
func ValidTopicName(name string) bool { return topicNameRE.MatchString(name) }

// TopicConfig is the per-topic configuration stored in the metadata.
type TopicConfig struct {
	Partitions        int32
	ReplicationFactor int32
	RetentionMs       int64
	RetentionBytes    int64
	SegmentBytes      int64
	Compact           bool
	DeleteRetentionMs int64
}

// Acks selects the producer acknowledgement level.
type Acks int8

const (
	// AcksNone returns before the batch is replicated: at-most-once.
	AcksNone Acks = 0
	// AcksLeader returns once the leader has persisted the proposal locally. The
	// batch can still be lost if the leader fails before replication.
	AcksLeader Acks = 1
	// AcksAll returns after the batch is committed by a majority and applied.
	AcksAll Acks = -1
)

// ProduceReq appends one encoded batch (offsets 0..n-1) to a partition.
type ProduceReq struct {
	Topic     string
	Partition int32
	Batch     []byte
	Acks      Acks
	ClientID  string
}

type ProduceResp struct {
	Err        ErrCode
	BaseOffset int64 // -1 when unknown (AcksNone, AcksLeader)
	Leader     int32 // hint when Err == ErrNotLeader
	Duplicate  bool  // the batch was recognised as a retry and not appended again
	ThrottleMs int32
}

type FetchReq struct {
	Topic     string
	Partition int32
	Offset    int64
	MaxBytes  int32
	MaxWaitMs int32
	ClientID  string
}

type FetchResp struct {
	Err         ErrCode
	Leader      int32
	LogStart    int64
	HighWater   int64 // end offset of committed data
	NextOffset  int64
	Batches     []byte
	ThrottleMs  int32
	StartOffset int64 // valid range start when Err == ErrOffsetOutOfRange
}

// OffsetSpec values for ListOffsets.
const (
	OffsetEarliest int64 = -2
	OffsetLatest   int64 = -1
)

type ListOffsetsResp struct {
	Err    ErrCode
	Leader int32
	Offset int64
}

type BrokerInfo struct {
	ID    int32
	Addr  string
	Alive bool
}

type PartitionInfo struct {
	ID       int32
	Leader   int32
	Term     uint64
	Replicas []int32
	Target   []int32
}

type TopicInfo struct {
	Name       string
	Err        ErrCode
	Config     TopicConfig
	Partitions []PartitionInfo
}

type MetadataResp struct {
	Controller int32
	Brokers    []BrokerInfo
	Topics     []TopicInfo
}

type CreateTopicResp struct {
	Err        ErrCode
	Controller int32
}

type JoinGroupReq struct {
	Group     string
	Member    string // empty: the broker allocates an id
	Topics    []string
	SessionMs int64
	Assignor  string
}

type JoinGroupResp struct {
	Err        ErrCode
	Controller int32
	Member     string
	Generation int32
	Assignment []TP
}

type GroupResp struct {
	Err        ErrCode
	Controller int32
	Generation int32
}

type CommitReq struct {
	Group      string
	Member     string
	Generation int32 // -1 for a standalone commit
	Offsets    map[TP]int64
}

type FetchOffsetsResp struct {
	Err        ErrCode
	Controller int32
	Offsets    map[TP]int64
}

type PIDResp struct {
	Err        ErrCode
	Controller int32
	ProducerID int64
}

type AdminResp struct {
	Err        ErrCode
	Controller int32
}
