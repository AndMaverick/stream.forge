package wire

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"streamforge/internal/cluster"
	"streamforge/internal/codec"
)

func TestFrameRoundTripAndLimits(t *testing.T) {
	var buf bytes.Buffer
	for _, p := range [][]byte{[]byte("a"), {}, bytes.Repeat([]byte("x"), 70000)} {
		if err := WriteFrame(&buf, p); err != nil {
			t.Fatal(err)
		}
	}
	br := bufio.NewReader(&buf)
	for _, want := range []int{1, 0, 70000} {
		p, err := ReadFrame(br, 1<<20)
		if err != nil || len(p) != want {
			t.Fatalf("frame: %d %v", len(p), err)
		}
	}
	if _, err := ReadFrame(br, 1<<20); err != io.EOF {
		t.Fatalf("clean end must be io.EOF, got %v", err)
	}
	// A forged huge length is rejected before allocating.
	huge := []byte{0xFF, 0xFF, 0xFF, 0xFF, 1}
	if _, err := ReadFrame(bufio.NewReader(bytes.NewReader(huge)), 1<<20); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("huge frame: %v", err)
	}
	if _, err := ReadFrame(bufio.NewReader(bytes.NewReader([]byte{0, 0, 0, 9, 1, 2})), 1<<20); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated frame: %v", err)
	}
	if _, err := ReadFrame(bufio.NewReader(bytes.NewReader([]byte{0, 0})), 0); err == nil {
		t.Fatal("truncated header")
	}
}

func TestRequestResponseEnvelope(t *testing.T) {
	api, corr, body, err := DecodeRequest(EncodeRequest(APIFetch, 77, []byte("xyz")))
	if err != nil || api != APIFetch || corr != 77 || string(body) != "xyz" {
		t.Fatal(api, corr, body, err)
	}
	c, b, err := DecodeResponse(EncodeResponse(5, []byte("q")))
	if err != nil || c != 5 || string(b) != "q" {
		t.Fatal(c, b, err)
	}
	if _, _, _, err := DecodeRequest([]byte{1, 2}); err == nil {
		t.Fatal("short request")
	}
	if _, _, err := DecodeResponse([]byte{1}); err == nil {
		t.Fatal("short response")
	}
	for k := uint8(0); k < 30; k++ {
		if ValidAPI(k) != (k >= 1 && k <= 14) {
			t.Fatalf("ValidAPI(%d)", k)
		}
		if APIName(k) == "" && k != 0 && ValidAPI(k) {
			t.Fatal("unnamed api")
		}
	}
}

func TestMessageRoundTrips(t *testing.T) {
	cfg := cluster.TopicConfig{Partitions: 3, ReplicationFactor: 2, RetentionMs: 1, RetentionBytes: 2, SegmentBytes: 3, Compact: true, DeleteRetentionMs: 4}
	tps := []cluster.TP{{Topic: "a", Partition: 1}, {Topic: "b", Partition: 0}}
	cases := []struct {
		name string
		in   any
		enc  func() []byte
		dec  func([]byte) (any, error)
	}{
		{"produce req", cluster.ProduceReq{Topic: "t", Partition: 2, Batch: []byte{1, 2, 3}, Acks: cluster.AcksAll, ClientID: "c"},
			func() []byte {
				return EncodeProduceReq(cluster.ProduceReq{Topic: "t", Partition: 2, Batch: []byte{1, 2, 3}, Acks: cluster.AcksAll, ClientID: "c"})
			},
			func(b []byte) (any, error) { return DecodeProduceReq(b) }},
		{"produce resp", cluster.ProduceResp{Err: cluster.ErrNotLeader, BaseOffset: -1, Leader: 3, Duplicate: true, ThrottleMs: 40},
			func() []byte {
				return EncodeProduceResp(cluster.ProduceResp{Err: cluster.ErrNotLeader, BaseOffset: -1, Leader: 3, Duplicate: true, ThrottleMs: 40})
			},
			func(b []byte) (any, error) { return DecodeProduceResp(b) }},
		{"fetch req", cluster.FetchReq{Topic: "t", Partition: 1, Offset: 9, MaxBytes: 100, MaxWaitMs: 50, ClientID: "c"},
			func() []byte {
				return EncodeFetchReq(cluster.FetchReq{Topic: "t", Partition: 1, Offset: 9, MaxBytes: 100, MaxWaitMs: 50, ClientID: "c"})
			},
			func(b []byte) (any, error) { return DecodeFetchReq(b) }},
		{"fetch resp", cluster.FetchResp{Err: cluster.ErrNone, Leader: 1, LogStart: 2, HighWater: 30, NextOffset: 20, ThrottleMs: 1, StartOffset: 5, Batches: []byte("data")},
			func() []byte {
				return EncodeFetchResp(cluster.FetchResp{Err: cluster.ErrNone, Leader: 1, LogStart: 2, HighWater: 30, NextOffset: 20, ThrottleMs: 1, StartOffset: 5, Batches: []byte("data")})
			},
			func(b []byte) (any, error) { return DecodeFetchResp(b) }},
		{"list offsets req", ListOffsetsReq{Topic: "t", Partition: 4, Spec: -2},
			func() []byte { return EncodeListOffsetsReq(ListOffsetsReq{Topic: "t", Partition: 4, Spec: -2}) },
			func(b []byte) (any, error) { return DecodeListOffsetsReq(b) }},
		{"list offsets resp", cluster.ListOffsetsResp{Err: cluster.ErrNone, Leader: 2, Offset: 99},
			func() []byte {
				return EncodeListOffsetsResp(cluster.ListOffsetsResp{Err: cluster.ErrNone, Leader: 2, Offset: 99})
			},
			func(b []byte) (any, error) { return DecodeListOffsetsResp(b) }},
		{"create req", CreateTopicReq{Name: "n", Config: cfg},
			func() []byte { return EncodeCreateTopicReq(CreateTopicReq{Name: "n", Config: cfg}) },
			func(b []byte) (any, error) { return DecodeCreateTopicReq(b) }},
		{"create resp", cluster.CreateTopicResp{Err: cluster.ErrTopicExists, Controller: 2},
			func() []byte {
				return EncodeCreateTopicResp(cluster.CreateTopicResp{Err: cluster.ErrTopicExists, Controller: 2})
			},
			func(b []byte) (any, error) { return DecodeCreateTopicResp(b) }},
		{"reassign req", ReassignReq{Topic: "t", Partition: 1, Target: []int32{1, 2, 3}},
			func() []byte {
				return EncodeReassignReq(ReassignReq{Topic: "t", Partition: 1, Target: []int32{1, 2, 3}})
			},
			func(b []byte) (any, error) { return DecodeReassignReq(b) }},
		{"admin resp", cluster.AdminResp{Err: cluster.ErrInProgress, Controller: 1},
			func() []byte { return EncodeAdminResp(cluster.AdminResp{Err: cluster.ErrInProgress, Controller: 1}) },
			func(b []byte) (any, error) { return DecodeAdminResp(b) }},
		{"join req", cluster.JoinGroupReq{Group: "g", Member: "m", Topics: []string{"a", "b"}, SessionMs: 5000, Assignor: "range"},
			func() []byte {
				return EncodeJoinGroupReq(cluster.JoinGroupReq{Group: "g", Member: "m", Topics: []string{"a", "b"}, SessionMs: 5000, Assignor: "range"})
			},
			func(b []byte) (any, error) { return DecodeJoinGroupReq(b) }},
		{"join resp", cluster.JoinGroupResp{Err: cluster.ErrNone, Controller: 1, Member: "m", Generation: 4, Assignment: tps},
			func() []byte {
				return EncodeJoinGroupResp(cluster.JoinGroupResp{Err: cluster.ErrNone, Controller: 1, Member: "m", Generation: 4, Assignment: tps})
			},
			func(b []byte) (any, error) { return DecodeJoinGroupResp(b) }},
		{"group req", GroupReq{Group: "g", Member: "m", Generation: 3},
			func() []byte { return EncodeGroupReq(GroupReq{Group: "g", Member: "m", Generation: 3}) },
			func(b []byte) (any, error) { return DecodeGroupReq(b) }},
		{"group resp", cluster.GroupResp{Err: cluster.ErrIllegalGeneration, Controller: 2, Generation: 9},
			func() []byte {
				return EncodeGroupResp(cluster.GroupResp{Err: cluster.ErrIllegalGeneration, Controller: 2, Generation: 9})
			},
			func(b []byte) (any, error) { return DecodeGroupResp(b) }},
		{"commit req", cluster.CommitReq{Group: "g", Member: "m", Generation: -1, Offsets: map[cluster.TP]int64{tps[0]: 5, tps[1]: 6}},
			func() []byte {
				return EncodeCommitReq(cluster.CommitReq{Group: "g", Member: "m", Generation: -1, Offsets: map[cluster.TP]int64{tps[0]: 5, tps[1]: 6}})
			},
			func(b []byte) (any, error) { return DecodeCommitReq(b) }},
		{"fetch offsets req", FetchOffsetsReq{Group: "g", Partitions: tps},
			func() []byte { return EncodeFetchOffsetsReq(FetchOffsetsReq{Group: "g", Partitions: tps}) },
			func(b []byte) (any, error) { return DecodeFetchOffsetsReq(b) }},
		{"fetch offsets resp", cluster.FetchOffsetsResp{Err: cluster.ErrNone, Controller: 1, Offsets: map[cluster.TP]int64{tps[0]: -1, tps[1]: 77}},
			func() []byte {
				return EncodeFetchOffsetsResp(cluster.FetchOffsetsResp{Err: cluster.ErrNone, Controller: 1, Offsets: map[cluster.TP]int64{tps[0]: -1, tps[1]: 77}})
			},
			func(b []byte) (any, error) { return DecodeFetchOffsetsResp(b) }},
		{"pid resp", cluster.PIDResp{Err: cluster.ErrNone, Controller: 1, ProducerID: 1 << 40},
			func() []byte {
				return EncodePIDResp(cluster.PIDResp{Err: cluster.ErrNone, Controller: 1, ProducerID: 1 << 40})
			},
			func(b []byte) (any, error) { return DecodePIDResp(b) }},
		{"metadata req", []string{"a", "b"},
			func() []byte { return EncodeMetadataReq([]string{"a", "b"}) },
			func(b []byte) (any, error) { return DecodeMetadataReq(b) }},
		{"metadata resp", cluster.MetadataResp{Controller: 2, Brokers: []cluster.BrokerInfo{{ID: 1, Addr: "h:1", Alive: true}, {ID: 2, Addr: "h:2"}},
			Topics: []cluster.TopicInfo{{Name: "t", Config: cfg, Partitions: []cluster.PartitionInfo{{ID: 0, Leader: 1, Term: 3, Replicas: []int32{1, 2}, Target: []int32{2}}}}, {Name: "x", Err: cluster.ErrUnknownTopic}}},
			func() []byte {
				return EncodeMetadataResp(cluster.MetadataResp{Controller: 2, Brokers: []cluster.BrokerInfo{{ID: 1, Addr: "h:1", Alive: true}, {ID: 2, Addr: "h:2"}},
					Topics: []cluster.TopicInfo{{Name: "t", Config: cfg, Partitions: []cluster.PartitionInfo{{ID: 0, Leader: 1, Term: 3, Replicas: []int32{1, 2}, Target: []int32{2}}}}, {Name: "x", Err: cluster.ErrUnknownTopic}}})
			},
			func(b []byte) (any, error) { return DecodeMetadataResp(b) }},
		{"status", StatusInfo{ID: 1, Controller: 2, MetaReady: true, MetaTerm: 3, MetaApplied: 4, Topics: 5, Groups: 6, PendingBytes: 7, PeakPending: 8,
			Counters:   map[string]uint64{"a": 1, "b": 2},
			Partitions: []PartitionState{{TP: tps[0], Role: "leader", Term: 1, Lead: 1, Commit: 2, Applied: 3, LogStart: 4, LogEnd: 5, LogBytes: 6, Segments: 7, Degraded: true, Voters: []int32{1, 2}, Learners: []int32{3}}}},
			func() []byte {
				return EncodeStatusResp(StatusInfo{ID: 1, Controller: 2, MetaReady: true, MetaTerm: 3, MetaApplied: 4, Topics: 5, Groups: 6, PendingBytes: 7, PeakPending: 8,
					Counters:   map[string]uint64{"a": 1, "b": 2},
					Partitions: []PartitionState{{TP: tps[0], Role: "leader", Term: 1, Lead: 1, Commit: 2, Applied: 3, LogStart: 4, LogEnd: 5, LogBytes: 6, Segments: 7, Degraded: true, Voters: []int32{1, 2}, Learners: []int32{3}}}})
			},
			func(b []byte) (any, error) { return DecodeStatusResp(b) }},
	}
	for _, tc := range cases {
		raw := tc.enc()
		got, err := tc.dec(raw)
		if err != nil || !reflect.DeepEqual(got, tc.in) {
			t.Errorf("%s: round trip failed: %v\n got %#v\nwant %#v", tc.name, err, got, tc.in)
			continue
		}
		// Encoding is canonical and every truncation is rejected, never panics.
		if string(tc.enc()) != string(raw) {
			t.Errorf("%s: nondeterministic encoding", tc.name)
		}
		for n := 0; n < len(raw); n++ {
			if _, err := tc.dec(raw[:n]); err == nil {
				t.Errorf("%s: truncation to %d of %d bytes accepted", tc.name, n, len(raw))
				break
			}
		}
		if _, err := tc.dec(append(append([]byte(nil), raw...), 0)); err == nil {
			t.Errorf("%s: trailing byte accepted", tc.name)
		}
	}
}

func FuzzDecoders(f *testing.F) {
	f.Add(EncodeProduceReq(cluster.ProduceReq{Topic: "t", Batch: []byte{1}}))
	f.Add(EncodeMetadataResp(cluster.MetadataResp{Brokers: []cluster.BrokerInfo{{ID: 1}}}))
	f.Add(EncodeCommitReq(cluster.CommitReq{Offsets: map[cluster.TP]int64{{Topic: "a"}: 1}}))
	f.Add([]byte{0, 0, 0, 200, 1, 2})
	f.Fuzz(func(t *testing.T, b []byte) {
		DecodeProduceReq(b)
		DecodeProduceResp(b)
		DecodeFetchReq(b)
		DecodeFetchResp(b)
		DecodeListOffsetsReq(b)
		DecodeMetadataReq(b)
		DecodeMetadataResp(b)
		DecodeCreateTopicReq(b)
		DecodeReassignReq(b)
		DecodeJoinGroupReq(b)
		DecodeJoinGroupResp(b)
		DecodeGroupReq(b)
		DecodeCommitReq(b)
		DecodeFetchOffsetsReq(b)
		DecodeFetchOffsetsResp(b)
		DecodeStatusResp(b)
		DecodeRequest(b)
		DecodeResponse(b)
	})
}

func testAuth(t *testing.T) *Auth {
	a := &Auth{ClusterKey: "0123456789abcdef-cluster", Users: []User{
		{Name: "root", Secret: "root-secret-123", Admin: true},
		{Name: "app", Secret: "app-secret-123", Rules: []Rule{
			{Allow: []string{"produce"}, Resources: []string{"orders.*", "audit"}},
			{Allow: []string{"consume", "group"}, Resources: []string{"*"}},
		}},
		{Name: "ro", Secret: "ro-secret-1234", Rules: []Rule{{Allow: []string{"consume"}, Resources: []string{"public"}}}},
	}}
	if err := a.Init(); err != nil {
		t.Fatal(err)
	}
	return a
}

func TestAccessControl(t *testing.T) {
	a := testAuth(t)
	type c struct {
		user string
		op   Op
		res  string
		want bool
	}
	for _, tc := range []c{
		{"root", OpAdmin, "anything", true}, {"root", OpProduce, "x", true},
		{"app", OpProduce, "orders.eu", true}, {"app", OpProduce, "orders.", true}, {"app", OpProduce, "audit", true},
		{"app", OpProduce, "audit2", false}, {"app", OpProduce, "billing", false}, {"app", OpAdmin, "orders.eu", false},
		{"app", OpConsume, "billing", true}, {"app", OpGroup, "g1", true},
		{"ro", OpConsume, "public", true}, {"ro", OpConsume, "private", false}, {"ro", OpProduce, "public", false},
		{"ghost", OpConsume, "public", false}, {"", OpConsume, "public", false},
	} {
		if got := a.Allowed(tc.user, tc.op, tc.res); got != tc.want {
			t.Errorf("Allowed(%q, %d, %q) = %v, want %v", tc.user, tc.op, tc.res, got, tc.want)
		}
	}
	var anon *Auth
	if !anon.Allowed("x", OpAdmin, "y") {
		t.Fatal("nil auth is anonymous mode")
	}
}

func TestAuthValidation(t *testing.T) {
	bad := []Auth{
		{ClusterKey: "short"},
		{ClusterKey: "0123456789abcdef-cluster", Users: []User{{Name: "", Secret: "12345678"}}},
		{ClusterKey: "0123456789abcdef-cluster", Users: []User{{Name: "a", Secret: "short"}}},
		{ClusterKey: "0123456789abcdef-cluster", Users: []User{{Name: "a", Secret: "12345678"}, {Name: "a", Secret: "12345678"}}},
		{ClusterKey: "0123456789abcdef-cluster", Users: []User{{Name: "a", Secret: "12345678", Rules: []Rule{{Allow: []string{"fly"}}}}}},
	}
	for i := range bad {
		if bad[i].Init() == nil {
			t.Errorf("case %d accepted", i)
		}
	}
	dir := t.TempDir()
	p := filepath.Join(dir, "auth.json")
	os.WriteFile(p, []byte(`{"cluster_key":"0123456789abcdef-cluster","users":[{"name":"u","secret":"secret-secret","admin":true}]}`), 0o600)
	a, err := LoadAuth(p)
	if err != nil || !a.Allowed("u", OpAdmin, "t") {
		t.Fatal(err)
	}
	os.WriteFile(p, []byte(`{not json`), 0o600)
	if _, err := LoadAuth(p); err == nil {
		t.Fatal("bad json accepted")
	}
	if _, err := LoadAuth(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("missing file accepted")
	}
}

func handshake(t *testing.T, auth *Auth, kind uint8, user, secret string, peerID int32) (Session, error, error) {
	t.Helper()
	cc, sc := net.Pipe()
	defer cc.Close()
	defer sc.Close()
	type res struct {
		s   Session
		err error
	}
	ch := make(chan res, 1)
	go func() {
		s, err := ServerHandshake(sc, bufio.NewReader(sc), auth, 7, 2*time.Second)
		ch <- res{s, err}
	}()
	_, cerr := ClientHandshake(cc, bufio.NewReader(cc), kind, user, secret, peerID, 2*time.Second)
	cc.Close()
	r := <-ch
	return r.s, cerr, r.err
}

func TestHandshake(t *testing.T) {
	a := testAuth(t)
	if s, cerr, serr := handshake(t, a, KindClient, "app", "app-secret-123", 0); cerr != nil || serr != nil || s.User != "app" || s.Kind != KindClient {
		t.Fatalf("valid client: %+v %v %v", s, cerr, serr)
	}
	if s, cerr, serr := handshake(t, a, KindPeer, "", "0123456789abcdef-cluster", 3); cerr != nil || serr != nil || s.PeerID != 3 || s.Kind != KindPeer {
		t.Fatalf("valid peer: %+v %v %v", s, cerr, serr)
	}
	for name, tc := range map[string]struct {
		kind         uint8
		user, secret string
	}{
		"wrong secret":      {KindClient, "app", "wrong-secret-0"},
		"unknown user":      {KindClient, "mallory", "app-secret-123"},
		"client as peer":    {KindPeer, "", "app-secret-123"},
		"peer key as user":  {KindClient, "app", "0123456789abcdef-cluster"},
		"anonymous refused": {KindClient, "", ""},
	} {
		_, cerr, serr := handshake(t, a, tc.kind, tc.user, tc.secret, 1)
		if cerr == nil || serr == nil {
			t.Errorf("%s: accepted (client %v, server %v)", name, cerr, serr)
		}
	}
	// Anonymous server: clients may connect, peers may not.
	if _, cerr, serr := handshake(t, nil, KindClient, "", "", 0); cerr != nil || serr != nil {
		t.Fatalf("anonymous: %v %v", cerr, serr)
	}
	if _, cerr, serr := handshake(t, nil, KindPeer, "", "whatever-key", 2); cerr == nil || serr == nil {
		t.Fatal("peer joined an unauthenticated server")
	}
}

func TestClientRejectsServerThatCannotProveTheSecret(t *testing.T) {
	cc, sc := net.Pipe()
	defer cc.Close()
	defer sc.Close()
	// An impostor that advertises authentication, accepts any credentials and
	// answers with a made-up proof.
	go func() {
		w := codec.Writer{}
		w.Buf = append(w.Buf, "SFG1"...)
		w.U8(1)
		w.I32(1)
		w.Bool(true)
		w.Bytes(make([]byte, 32))
		WriteFrame(sc, w.Buf)
		ReadFrame(bufio.NewReader(sc), 4096)
		r := codec.Writer{}
		r.Bool(true)
		r.Bytes([]byte("not a real proof"))
		WriteFrame(sc, r.Buf)
	}()
	_, err := ClientHandshake(cc, bufio.NewReader(cc), KindClient, "app", "app-secret-123", 0, time.Second)
	if !errors.Is(err, ErrAuth) {
		t.Fatalf("a server that cannot prove it knows the secret must be refused, got %v", err)
	}
}

func TestHandshakeGarbageAndTimeouts(t *testing.T) {
	a := testAuth(t)
	cc, sc := net.Pipe()
	defer cc.Close()
	defer sc.Close()
	done := make(chan error, 1)
	go func() {
		_, err := ServerHandshake(sc, bufio.NewReader(sc), a, 1, 2*time.Second)
		done <- err
	}()
	br := bufio.NewReader(cc)
	ReadFrame(br, 4096)
	WriteFrame(cc, []byte("garbage that is not a hello"))
	if err := <-done; err == nil {
		t.Fatal("garbage hello accepted")
	}
	// A client that never answers is dropped when the deadline passes.
	cc2, sc2 := net.Pipe()
	defer cc2.Close()
	defer sc2.Close()
	go io.Copy(io.Discard, cc2)
	start := time.Now()
	_, err := ServerHandshake(sc2, bufio.NewReader(sc2), a, 1, 150*time.Millisecond)
	if err == nil || time.Since(start) > 2*time.Second {
		t.Fatalf("silent client: %v after %v", err, time.Since(start))
	}
	// A client talking to something that is not a stream.forge server.
	cc3, sc3 := net.Pipe()
	defer cc3.Close()
	defer sc3.Close()
	go func() { WriteFrame(sc3, []byte(fmt.Sprintf("HTTP/1.1 400 Bad Request %s", strings.Repeat("x", 30)))) }()
	if _, err := ClientHandshake(cc3, bufio.NewReader(cc3), KindClient, "", "", 0, time.Second); err == nil {
		t.Fatal("foreign server accepted")
	}
}
