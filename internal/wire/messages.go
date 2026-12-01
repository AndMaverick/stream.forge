package wire

import (
	"fmt"
	"sort"

	"streamforge/internal/cluster"
	"streamforge/internal/codec"
)

// API keys of client requests.
const (
	APIProduce uint8 = iota + 1
	APIFetch
	APIListOffsets
	APIMetadata
	APICreateTopic
	APIReassign
	APIJoinGroup
	APIHeartbeat
	APILeaveGroup
	APICommit
	APIFetchOffsets
	APIAllocPID
	APIStatus
	APIPing
	apiMax
)

// APIName names an api key for logs and metrics.
func APIName(k uint8) string {
	names := [...]string{"", "produce", "fetch", "list_offsets", "metadata", "create_topic", "reassign", "join_group",
		"heartbeat", "leave_group", "commit", "fetch_offsets", "alloc_pid", "status", "ping"}
	if int(k) < len(names) {
		return names[k]
	}
	return fmt.Sprintf("api(%d)", k)
}

// ValidAPI reports whether k is a known api key.
func ValidAPI(k uint8) bool { return k >= APIProduce && k < apiMax }

// Request header: api key, correlation id. Response header: correlation id.

// EncodeRequest builds a request frame payload.
func EncodeRequest(api uint8, corr uint32, body []byte) []byte {
	w := codec.Writer{Buf: make([]byte, 0, 5+len(body))}
	w.U8(api)
	w.U32(corr)
	w.Buf = append(w.Buf, body...)
	return w.Buf
}

// DecodeRequest splits a request payload.
func DecodeRequest(p []byte) (api uint8, corr uint32, body []byte, err error) {
	r := codec.NewReader(p)
	api, corr = r.U8(), r.U32()
	if err = r.Err(); err != nil {
		return
	}
	return api, corr, p[5:], nil
}

// EncodeResponse builds a response frame payload.
func EncodeResponse(corr uint32, body []byte) []byte {
	w := codec.Writer{Buf: make([]byte, 0, 4+len(body))}
	w.U32(corr)
	w.Buf = append(w.Buf, body...)
	return w.Buf
}

// DecodeResponse splits a response payload.
func DecodeResponse(p []byte) (corr uint32, body []byte, err error) {
	r := codec.NewReader(p)
	corr = r.U32()
	if err = r.Err(); err != nil {
		return
	}
	return corr, p[4:], nil
}

// ---- shared pieces ----

func putTP(w *codec.Writer, tp cluster.TP) { w.Str(tp.Topic); w.I32(tp.Partition) }
func getTP(r *codec.Reader) cluster.TP     { return cluster.TP{Topic: r.Str(), Partition: r.I32()} }

func putTPs(w *codec.Writer, tps []cluster.TP) {
	w.U32(uint32(len(tps)))
	for _, tp := range tps {
		putTP(w, tp)
	}
}

func getTPs(r *codec.Reader) []cluster.TP {
	n := r.Count(8)
	if n == 0 {
		return nil
	}
	out := make([]cluster.TP, n)
	for i := range out {
		out[i] = getTP(r)
	}
	return out
}

func putI32s(w *codec.Writer, v []int32) {
	w.U32(uint32(len(v)))
	for _, x := range v {
		w.I32(x)
	}
}

func getI32s(r *codec.Reader) []int32 {
	n := r.Count(4)
	if n == 0 {
		return nil
	}
	out := make([]int32, n)
	for i := range out {
		out[i] = r.I32()
	}
	return out
}

func putStrs(w *codec.Writer, v []string) {
	w.U32(uint32(len(v)))
	for _, x := range v {
		w.Str(x)
	}
}

func getStrs(r *codec.Reader) []string {
	n := r.Count(4)
	if n == 0 {
		return nil
	}
	out := make([]string, n)
	for i := range out {
		out[i] = r.Str()
	}
	return out
}

func putCfg(w *codec.Writer, c cluster.TopicConfig) {
	w.I32(c.Partitions)
	w.I32(c.ReplicationFactor)
	w.I64(c.RetentionMs)
	w.I64(c.RetentionBytes)
	w.I64(c.SegmentBytes)
	w.Bool(c.Compact)
	w.I64(c.DeleteRetentionMs)
}

func getCfg(r *codec.Reader) cluster.TopicConfig {
	return cluster.TopicConfig{Partitions: r.I32(), ReplicationFactor: r.I32(), RetentionMs: r.I64(), RetentionBytes: r.I64(),
		SegmentBytes: r.I64(), Compact: r.Bool(), DeleteRetentionMs: r.I64()}
}

func err16(w *codec.Writer, e cluster.ErrCode) { w.U16(uint16(e)) }
func getErr(r *codec.Reader) cluster.ErrCode   { return cluster.ErrCode(r.U16()) }

// finish returns the encoded buffer.
func finish(w *codec.Writer) []byte { return w.Buf }

// ---- produce ----

func EncodeProduceReq(q cluster.ProduceReq) []byte {
	w := codec.Writer{}
	w.Str(q.Topic)
	w.I32(q.Partition)
	w.U8(uint8(q.Acks))
	w.Str(q.ClientID)
	w.Bytes(q.Batch)
	return finish(&w)
}

func DecodeProduceReq(b []byte) (cluster.ProduceReq, error) {
	r := codec.NewReader(b)
	q := cluster.ProduceReq{Topic: r.Str(), Partition: r.I32(), Acks: cluster.Acks(int8(r.U8())), ClientID: r.Str(), Batch: r.BytesNoCopy()}
	return q, r.Done()
}

func EncodeProduceResp(p cluster.ProduceResp) []byte {
	w := codec.Writer{}
	err16(&w, p.Err)
	w.I64(p.BaseOffset)
	w.I32(p.Leader)
	w.Bool(p.Duplicate)
	w.I32(p.ThrottleMs)
	return finish(&w)
}

func DecodeProduceResp(b []byte) (cluster.ProduceResp, error) {
	r := codec.NewReader(b)
	p := cluster.ProduceResp{Err: getErr(r), BaseOffset: r.I64(), Leader: r.I32(), Duplicate: r.Bool(), ThrottleMs: r.I32()}
	return p, r.Done()
}

// ---- fetch ----

func EncodeFetchReq(q cluster.FetchReq) []byte {
	w := codec.Writer{}
	w.Str(q.Topic)
	w.I32(q.Partition)
	w.I64(q.Offset)
	w.I32(q.MaxBytes)
	w.I32(q.MaxWaitMs)
	w.Str(q.ClientID)
	return finish(&w)
}

func DecodeFetchReq(b []byte) (cluster.FetchReq, error) {
	r := codec.NewReader(b)
	q := cluster.FetchReq{Topic: r.Str(), Partition: r.I32(), Offset: r.I64(), MaxBytes: r.I32(), MaxWaitMs: r.I32(), ClientID: r.Str()}
	return q, r.Done()
}

func EncodeFetchResp(p cluster.FetchResp) []byte {
	w := codec.Writer{Buf: make([]byte, 0, 48+len(p.Batches))}
	err16(&w, p.Err)
	w.I32(p.Leader)
	w.I64(p.LogStart)
	w.I64(p.HighWater)
	w.I64(p.NextOffset)
	w.I32(p.ThrottleMs)
	w.I64(p.StartOffset)
	w.Bytes(p.Batches)
	return finish(&w)
}

func DecodeFetchResp(b []byte) (cluster.FetchResp, error) {
	r := codec.NewReader(b)
	p := cluster.FetchResp{Err: getErr(r), Leader: r.I32(), LogStart: r.I64(), HighWater: r.I64(), NextOffset: r.I64(),
		ThrottleMs: r.I32(), StartOffset: r.I64(), Batches: r.BytesNoCopy()}
	return p, r.Done()
}

// ---- list offsets ----

// ListOffsetsReq asks for the earliest, latest or by-time offset of a partition.
type ListOffsetsReq struct {
	Topic     string
	Partition int32
	Spec      int64
}

func EncodeListOffsetsReq(q ListOffsetsReq) []byte {
	w := codec.Writer{}
	w.Str(q.Topic)
	w.I32(q.Partition)
	w.I64(q.Spec)
	return finish(&w)
}

func DecodeListOffsetsReq(b []byte) (ListOffsetsReq, error) {
	r := codec.NewReader(b)
	q := ListOffsetsReq{Topic: r.Str(), Partition: r.I32(), Spec: r.I64()}
	return q, r.Done()
}

func EncodeListOffsetsResp(p cluster.ListOffsetsResp) []byte {
	w := codec.Writer{}
	err16(&w, p.Err)
	w.I32(p.Leader)
	w.I64(p.Offset)
	return finish(&w)
}

func DecodeListOffsetsResp(b []byte) (cluster.ListOffsetsResp, error) {
	r := codec.NewReader(b)
	p := cluster.ListOffsetsResp{Err: getErr(r), Leader: r.I32(), Offset: r.I64()}
	return p, r.Done()
}

// ---- metadata ----

func EncodeMetadataReq(names []string) []byte {
	w := codec.Writer{}
	putStrs(&w, names)
	return finish(&w)
}

func DecodeMetadataReq(b []byte) ([]string, error) {
	r := codec.NewReader(b)
	n := getStrs(r)
	return n, r.Done()
}

func EncodeMetadataResp(m cluster.MetadataResp) []byte {
	w := codec.Writer{}
	w.I32(m.Controller)
	w.U32(uint32(len(m.Brokers)))
	for _, b := range m.Brokers {
		w.I32(b.ID)
		w.Str(b.Addr)
		w.Bool(b.Alive)
	}
	w.U32(uint32(len(m.Topics)))
	for _, t := range m.Topics {
		w.Str(t.Name)
		err16(&w, t.Err)
		putCfg(&w, t.Config)
		w.U32(uint32(len(t.Partitions)))
		for _, p := range t.Partitions {
			w.I32(p.ID)
			w.I32(p.Leader)
			w.U64(p.Term)
			putI32s(&w, p.Replicas)
			putI32s(&w, p.Target)
		}
	}
	return finish(&w)
}

func DecodeMetadataResp(b []byte) (cluster.MetadataResp, error) {
	r := codec.NewReader(b)
	m := cluster.MetadataResp{Controller: r.I32()}
	for i, n := 0, r.Count(9); i < n; i++ {
		m.Brokers = append(m.Brokers, cluster.BrokerInfo{ID: r.I32(), Addr: r.Str(), Alive: r.Bool()})
	}
	for i, n := 0, r.Count(8); i < n; i++ {
		t := cluster.TopicInfo{Name: r.Str(), Err: getErr(r), Config: getCfg(r)}
		for j, pn := 0, r.Count(24); j < pn; j++ {
			t.Partitions = append(t.Partitions, cluster.PartitionInfo{ID: r.I32(), Leader: r.I32(), Term: r.U64(), Replicas: getI32s(r), Target: getI32s(r)})
		}
		m.Topics = append(m.Topics, t)
	}
	return m, r.Done()
}

// ---- create topic ----

// CreateTopicReq creates a topic.
type CreateTopicReq struct {
	Name   string
	Config cluster.TopicConfig
}

func EncodeCreateTopicReq(q CreateTopicReq) []byte {
	w := codec.Writer{}
	w.Str(q.Name)
	putCfg(&w, q.Config)
	return finish(&w)
}

func DecodeCreateTopicReq(b []byte) (CreateTopicReq, error) {
	r := codec.NewReader(b)
	q := CreateTopicReq{Name: r.Str(), Config: getCfg(r)}
	return q, r.Done()
}

func EncodeCreateTopicResp(p cluster.CreateTopicResp) []byte {
	w := codec.Writer{}
	err16(&w, p.Err)
	w.I32(p.Controller)
	return finish(&w)
}

func DecodeCreateTopicResp(b []byte) (cluster.CreateTopicResp, error) {
	r := codec.NewReader(b)
	p := cluster.CreateTopicResp{Err: getErr(r), Controller: r.I32()}
	return p, r.Done()
}

// ---- reassign ----

// ReassignReq sets the target replica set of a partition.
type ReassignReq struct {
	Topic     string
	Partition int32
	Target    []int32
}

func EncodeReassignReq(q ReassignReq) []byte {
	w := codec.Writer{}
	w.Str(q.Topic)
	w.I32(q.Partition)
	putI32s(&w, q.Target)
	return finish(&w)
}

func DecodeReassignReq(b []byte) (ReassignReq, error) {
	r := codec.NewReader(b)
	q := ReassignReq{Topic: r.Str(), Partition: r.I32(), Target: getI32s(r)}
	return q, r.Done()
}

func EncodeAdminResp(p cluster.AdminResp) []byte {
	w := codec.Writer{}
	err16(&w, p.Err)
	w.I32(p.Controller)
	return finish(&w)
}

func DecodeAdminResp(b []byte) (cluster.AdminResp, error) {
	r := codec.NewReader(b)
	p := cluster.AdminResp{Err: getErr(r), Controller: r.I32()}
	return p, r.Done()
}

// ---- groups ----

func EncodeJoinGroupReq(q cluster.JoinGroupReq) []byte {
	w := codec.Writer{}
	w.Str(q.Group)
	w.Str(q.Member)
	putStrs(&w, q.Topics)
	w.I64(q.SessionMs)
	w.Str(q.Assignor)
	return finish(&w)
}

func DecodeJoinGroupReq(b []byte) (cluster.JoinGroupReq, error) {
	r := codec.NewReader(b)
	q := cluster.JoinGroupReq{Group: r.Str(), Member: r.Str(), Topics: getStrs(r), SessionMs: r.I64(), Assignor: r.Str()}
	return q, r.Done()
}

func EncodeJoinGroupResp(p cluster.JoinGroupResp) []byte {
	w := codec.Writer{}
	err16(&w, p.Err)
	w.I32(p.Controller)
	w.Str(p.Member)
	w.I32(p.Generation)
	putTPs(&w, p.Assignment)
	return finish(&w)
}

func DecodeJoinGroupResp(b []byte) (cluster.JoinGroupResp, error) {
	r := codec.NewReader(b)
	p := cluster.JoinGroupResp{Err: getErr(r), Controller: r.I32(), Member: r.Str(), Generation: r.I32(), Assignment: getTPs(r)}
	return p, r.Done()
}

// GroupReq identifies a group member (heartbeat, leave).
type GroupReq struct {
	Group      string
	Member     string
	Generation int32
}

func EncodeGroupReq(q GroupReq) []byte {
	w := codec.Writer{}
	w.Str(q.Group)
	w.Str(q.Member)
	w.I32(q.Generation)
	return finish(&w)
}

func DecodeGroupReq(b []byte) (GroupReq, error) {
	r := codec.NewReader(b)
	q := GroupReq{Group: r.Str(), Member: r.Str(), Generation: r.I32()}
	return q, r.Done()
}

func EncodeGroupResp(p cluster.GroupResp) []byte {
	w := codec.Writer{}
	err16(&w, p.Err)
	w.I32(p.Controller)
	w.I32(p.Generation)
	return finish(&w)
}

func DecodeGroupResp(b []byte) (cluster.GroupResp, error) {
	r := codec.NewReader(b)
	p := cluster.GroupResp{Err: getErr(r), Controller: r.I32(), Generation: r.I32()}
	return p, r.Done()
}

func sortedTPs(m map[cluster.TP]int64) []cluster.TP {
	keys := make([]cluster.TP, 0, len(m))
	for tp := range m {
		keys = append(keys, tp)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Topic != keys[j].Topic {
			return keys[i].Topic < keys[j].Topic
		}
		return keys[i].Partition < keys[j].Partition
	})
	return keys
}

func EncodeCommitReq(q cluster.CommitReq) []byte {
	w := codec.Writer{}
	w.Str(q.Group)
	w.Str(q.Member)
	w.I32(q.Generation)
	w.U32(uint32(len(q.Offsets)))
	for _, tp := range sortedTPs(q.Offsets) {
		putTP(&w, tp)
		w.I64(q.Offsets[tp])
	}
	return finish(&w)
}

func DecodeCommitReq(b []byte) (cluster.CommitReq, error) {
	r := codec.NewReader(b)
	q := cluster.CommitReq{Group: r.Str(), Member: r.Str(), Generation: r.I32(), Offsets: map[cluster.TP]int64{}}
	for i, n := 0, r.Count(16); i < n; i++ {
		tp := getTP(r)
		q.Offsets[tp] = r.I64()
	}
	return q, r.Done()
}

// FetchOffsetsReq asks for the committed offsets of a group.
type FetchOffsetsReq struct {
	Group      string
	Partitions []cluster.TP
}

func EncodeFetchOffsetsReq(q FetchOffsetsReq) []byte {
	w := codec.Writer{}
	w.Str(q.Group)
	putTPs(&w, q.Partitions)
	return finish(&w)
}

func DecodeFetchOffsetsReq(b []byte) (FetchOffsetsReq, error) {
	r := codec.NewReader(b)
	q := FetchOffsetsReq{Group: r.Str(), Partitions: getTPs(r)}
	return q, r.Done()
}

func EncodeFetchOffsetsResp(p cluster.FetchOffsetsResp) []byte {
	w := codec.Writer{}
	err16(&w, p.Err)
	w.I32(p.Controller)
	w.U32(uint32(len(p.Offsets)))
	for _, tp := range sortedTPs(p.Offsets) {
		putTP(&w, tp)
		w.I64(p.Offsets[tp])
	}
	return finish(&w)
}

func DecodeFetchOffsetsResp(b []byte) (cluster.FetchOffsetsResp, error) {
	r := codec.NewReader(b)
	p := cluster.FetchOffsetsResp{Err: getErr(r), Controller: r.I32(), Offsets: map[cluster.TP]int64{}}
	for i, n := 0, r.Count(16); i < n; i++ {
		tp := getTP(r)
		p.Offsets[tp] = r.I64()
	}
	return p, r.Done()
}

// ---- producer id ----

func EncodePIDResp(p cluster.PIDResp) []byte {
	w := codec.Writer{}
	err16(&w, p.Err)
	w.I32(p.Controller)
	w.I64(p.ProducerID)
	return finish(&w)
}

func DecodePIDResp(b []byte) (cluster.PIDResp, error) {
	r := codec.NewReader(b)
	p := cluster.PIDResp{Err: getErr(r), Controller: r.I32(), ProducerID: r.I64()}
	return p, r.Done()
}

// ---- status ----

// StatusInfo is the broker status returned to administrators.
type StatusInfo struct {
	ID           int32
	Controller   int32
	MetaReady    bool
	MetaTerm     uint64
	MetaApplied  uint64
	Topics       int32
	Groups       int32
	PendingBytes int64
	PeakPending  int64
	Counters     map[string]uint64
	Partitions   []PartitionState
}

// PartitionState is the local view of one replica.
type PartitionState struct {
	TP       cluster.TP
	Role     string
	Term     uint64
	Lead     int32
	Commit   uint64
	Applied  uint64
	LogStart int64
	LogEnd   int64
	LogBytes int64
	Segments int32
	Degraded bool
	Offline  bool
	Voters   []int32
	Learners []int32
}

func EncodeStatusResp(s StatusInfo) []byte {
	w := codec.Writer{}
	w.I32(s.ID)
	w.I32(s.Controller)
	w.Bool(s.MetaReady)
	w.U64(s.MetaTerm)
	w.U64(s.MetaApplied)
	w.I32(s.Topics)
	w.I32(s.Groups)
	w.I64(s.PendingBytes)
	w.I64(s.PeakPending)
	names := make([]string, 0, len(s.Counters))
	for k := range s.Counters {
		names = append(names, k)
	}
	sort.Strings(names)
	w.U32(uint32(len(names)))
	for _, k := range names {
		w.Str(k)
		w.U64(s.Counters[k])
	}
	w.U32(uint32(len(s.Partitions)))
	for _, p := range s.Partitions {
		putTP(&w, p.TP)
		w.Str(p.Role)
		w.U64(p.Term)
		w.I32(p.Lead)
		w.U64(p.Commit)
		w.U64(p.Applied)
		w.I64(p.LogStart)
		w.I64(p.LogEnd)
		w.I64(p.LogBytes)
		w.I32(p.Segments)
		w.Bool(p.Degraded)
		w.Bool(p.Offline)
		putI32s(&w, p.Voters)
		putI32s(&w, p.Learners)
	}
	return finish(&w)
}

func DecodeStatusResp(b []byte) (StatusInfo, error) {
	r := codec.NewReader(b)
	s := StatusInfo{ID: r.I32(), Controller: r.I32(), MetaReady: r.Bool(), MetaTerm: r.U64(), MetaApplied: r.U64(),
		Topics: r.I32(), Groups: r.I32(), PendingBytes: r.I64(), PeakPending: r.I64(), Counters: map[string]uint64{}}
	for i, n := 0, r.Count(12); i < n; i++ {
		k := r.Str()
		s.Counters[k] = r.U64()
	}
	for i, n := 0, r.Count(60); i < n; i++ {
		p := PartitionState{TP: getTP(r), Role: r.Str(), Term: r.U64(), Lead: r.I32(), Commit: r.U64(), Applied: r.U64(),
			LogStart: r.I64(), LogEnd: r.I64(), LogBytes: r.I64(), Segments: r.I32(), Degraded: r.Bool(), Offline: r.Bool(),
			Voters: getI32s(r), Learners: getI32s(r)}
		s.Partitions = append(s.Partitions, p)
	}
	return s, r.Done()
}
