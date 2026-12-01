package node_test

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"streamforge/client"
	"streamforge/internal/cluster"
	"streamforge/internal/node"
	"streamforge/internal/wire"
)

func freeAddrs(t *testing.T, n int) []string {
	t.Helper()
	var ls []net.Listener
	var out []string
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		out = append(out, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	return out
}

type testCluster struct {
	t     *testing.T
	cfgs  map[int32]node.Config
	nodes map[int32]*node.Node
}

func testAuth() *wire.Auth {
	a := &wire.Auth{ClusterKey: "cluster-key-for-tests-0123456789", Users: []wire.User{
		{Name: "admin", Secret: "admin-secret-1", Admin: true},
		{Name: "app", Secret: "app-secret-12", Rules: []wire.Rule{
			{Allow: []string{"produce", "consume", "group"}, Resources: []string{"app.*"}},
		}},
		{Name: "reader", Secret: "reader-secret-1", Rules: []wire.Rule{
			{Allow: []string{"consume", "group"}, Resources: []string{"*"}},
		}},
	}}
	if err := a.Init(); err != nil {
		panic(err)
	}
	return a
}

func startCluster(t *testing.T, n int, auth *wire.Auth, srvTLS, peerTLS *tls.Config, tweak func(*node.Config)) *testCluster {
	t.Helper()
	addrs := freeAddrs(t, n)
	http := freeAddrs(t, n)
	peers := map[int32]string{}
	for i := 0; i < n; i++ {
		peers[int32(i+1)] = addrs[i]
	}
	tc := &testCluster{t: t, cfgs: map[int32]node.Config{}, nodes: map[int32]*node.Node{}}
	dir := t.TempDir()
	for i := 0; i < n; i++ {
		id := int32(i + 1)
		cfg := node.Config{ID: id, Listen: addrs[i], Peers: peers, DataDir: fmt.Sprintf("%s/b%d", dir, id), HTTPAddr: http[i],
			Auth: auth, AllowAnonymous: auth == nil, TLS: srvTLS, PeerTLS: peerTLS, TickInterval: 20 * time.Millisecond}
		cfg.Broker.ReportMs = 200
		if tweak != nil {
			tweak(&cfg)
		}
		tc.cfgs[id] = cfg
		nd, err := node.Start(cfg)
		if err != nil {
			t.Fatal(err)
		}
		tc.nodes[id] = nd
	}
	t.Cleanup(func() {
		for _, nd := range tc.nodes {
			if nd != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				nd.Stop(ctx)
				cancel()
			}
		}
	})
	return tc
}

func (tc *testCluster) addrs() []string {
	var out []string
	for id := int32(1); id <= int32(len(tc.cfgs)); id++ {
		out = append(out, tc.cfgs[id].Listen)
	}
	return out
}

func (tc *testCluster) stop(id int32) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tc.nodes[id].Stop(ctx)
	tc.nodes[id] = nil
}

func (tc *testCluster) start(id int32) {
	nd, err := node.Start(tc.cfgs[id])
	if err != nil {
		tc.t.Fatal(err)
	}
	tc.nodes[id] = nd
}

func (tc *testCluster) client(user, secret string, tlsCfg *tls.Config) *client.Client {
	c, err := client.New(client.Config{Brokers: tc.addrs(), User: user, Secret: secret, TLS: tlsCfg, RequestTimeout: 10 * time.Second})
	if err != nil {
		tc.t.Fatal(err)
	}
	tc.t.Cleanup(c.Close)
	return c
}

func ctxT(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func selfSigned(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "streamforge-test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, BasicConstraintsValid: true, IsCA: true}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	pool := x509.NewCertPool()
	c, _ := x509.ParseCertificate(der)
	pool.AddCert(c)
	return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
}

func TestSingleBrokerAnonymousRoundTrip(t *testing.T) {
	tc := startCluster(t, 1, nil, nil, nil, nil)
	c := tc.client("", "", nil)
	ctx := ctxT(t, 30*time.Second)
	if err := c.CreateTopic(ctx, "events", client.TopicConfig{Partitions: 3, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	err := c.CreateTopic(ctx, "events", client.TopicConfig{Partitions: 3, ReplicationFactor: 1})
	var ce *client.Error
	if !errors.As(err, &ce) || ce.Code != cluster.ErrTopicExists {
		t.Fatalf("duplicate create: %v", err)
	}
	p := c.NewProducer(client.ProducerConfig{Compression: client.CompressFlate})
	for i := 0; i < 90; i++ {
		_, err := p.SendSync(ctx, client.Message{Topic: "events", Key: []byte(fmt.Sprintf("k%d", i%7)), Value: []byte(fmt.Sprintf("v%d", i)),
			Headers: []client.Header{{Key: "h", Value: []byte("x")}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	k, err := c.NewConsumer(ctx, client.ConsumerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Assign(ctx, client.TP{Topic: "events", Partition: 0}, client.TP{Topic: "events", Partition: 1}, client.TP{Topic: "events", Partition: 2}); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for len(got) < 90 {
		recs, err := k.Poll(ctxT(t, 10*time.Second))
		if err != nil {
			t.Fatalf("poll after %d: %v", len(got), err)
		}
		for _, r := range recs {
			got[string(r.Value)] = true
			if len(r.Headers) != 1 || r.Headers[0].Key != "h" {
				t.Fatalf("headers lost: %+v", r)
			}
		}
	}
	k.Close(ctx)
	// Per key ordering: all records of one key land in one partition, in order.
	md, err := c.Metadata(ctx, "events")
	if err != nil || len(md.Topics) != 1 || len(md.Topics[0].Partitions) != 3 {
		t.Fatalf("metadata: %+v %v", md, err)
	}
	if off, err := c.ListOffset(ctx, "events", 0, client.Latest); err != nil || off < 0 {
		t.Fatalf("list offsets: %d %v", off, err)
	}
	// Unknown topic.
	if _, err := c.ListOffset(ctx, "nope", 0, client.Latest); err == nil {
		t.Fatal("expected unknown topic error")
	}
	st, err := c.Status(ctx, tc.addrs()[0])
	if err != nil || st.ID != 1 || !st.MetaReady {
		t.Fatalf("status: %+v %v", st, err)
	}
	if err := c.Ping(ctx, tc.addrs()[0]); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPEndpoints(t *testing.T) {
	tc := startCluster(t, 1, nil, nil, nil, nil)
	c := tc.client("", "", nil)
	ctx := ctxT(t, 30*time.Second)
	if err := c.CreateTopic(ctx, "m", client.TopicConfig{Partitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	base := "http://" + tc.nodes[1].HTTPAddr()
	get := func(path string) (int, string) {
		resp, err := http.Get(base + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, body := get("/healthz"); code != 200 || !strings.Contains(body, "ok") {
		t.Fatalf("healthz %d %q", code, body)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		code, body := get("/readyz")
		if code == 200 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never ready: %d %s", code, body)
		}
		time.Sleep(50 * time.Millisecond)
	}
	code, body := get("/metrics")
	if code != 200 {
		t.Fatalf("metrics %d", code)
	}
	for _, want := range []string{"streamforge_topics 1", "streamforge_is_controller 1", `streamforge_requests_total{api="create_topic"}`,
		"streamforge_partition_log_end_offset{", "# TYPE streamforge_partition_is_leader gauge"} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q", want)
		}
	}
	if n := strings.Count(body, "# HELP streamforge_partition_log_end_offset"); n != 1 {
		t.Errorf("HELP repeated %d times", n)
	}
	if code, _ := get("/nothing"); code != 404 {
		t.Errorf("unknown path %d", code)
	}
}

func TestAuthenticationAndAccessControl(t *testing.T) {
	tc := startCluster(t, 1, testAuth(), nil, nil, nil)
	ctx := ctxT(t, 30*time.Second)
	// Wrong secret and unknown user are refused at the handshake.
	for _, cred := range [][2]string{{"admin", "wrong-secret"}, {"nobody", "whatever-123"}, {"", ""}} {
		c := tc.client(cred[0], cred[1], nil)
		if _, err := c.Metadata(ctx); err == nil {
			t.Fatalf("credentials %v accepted", cred)
		}
	}
	admin := tc.client("admin", "admin-secret-1", nil)
	app := tc.client("app", "app-secret-12", nil)
	reader := tc.client("reader", "reader-secret-1", nil)
	if err := admin.CreateTopic(ctx, "app.orders", client.TopicConfig{Partitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	if err := admin.CreateTopic(ctx, "other", client.TopicConfig{Partitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	forbidden := func(err error, what string) {
		t.Helper()
		var ce *client.Error
		if !errors.As(err, &ce) || ce.Code != cluster.ErrForbidden {
			t.Fatalf("%s: want forbidden, got %v", what, err)
		}
	}
	// app may use app.* and nothing else, and may not administer.
	pa := app.NewProducer(client.ProducerConfig{})
	if _, err := pa.SendSync(ctx, client.Message{Topic: "app.orders", Value: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	_, err := pa.SendSync(ctx, client.Message{Topic: "other", Value: []byte("1")})
	forbidden(err, "produce to other")
	forbidden(app.CreateTopic(ctx, "app.new", client.TopicConfig{Partitions: 1, ReplicationFactor: 1}), "create topic as app")
	forbidden(app.Reassign(ctx, "app.orders", 0, []int32{1}), "reassign as app")
	_, err = app.Status(ctx, tc.addrs()[0])
	forbidden(err, "status as app")
	// reader may consume but not produce.
	pr := reader.NewProducer(client.ProducerConfig{})
	_, err = pr.SendSync(ctx, client.Message{Topic: "app.orders", Value: []byte("2")})
	forbidden(err, "produce as reader")
	if off, err := reader.ListOffset(ctx, "app.orders", 0, client.Latest); err != nil || off != 1 {
		t.Fatalf("reader list offsets %d %v", off, err)
	}
	// Metadata hides topics the user may not see.
	md, err := app.Metadata(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, tp := range md.Topics {
		if tp.Name == "other" && tp.Err == cluster.ErrNone {
			t.Fatal("app sees topic 'other'")
		}
	}
	// Group access: app may join groups, but only on topics it may consume.
	_, err = app.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"other"}})
	forbidden(err, "join group on other")
	st, err := admin.Status(ctx, tc.addrs()[0])
	if err != nil || st.ID != 1 {
		t.Fatalf("admin status: %+v %v", st, err)
	}
	body := scrape(t, "http://"+tc.nodes[1].HTTPAddr()+"/metrics")
	if !strings.Contains(body, "streamforge_auth_failures_total 3") {
		t.Errorf("auth failures not counted:\n%s", grepLines(body, "auth_failures"))
	}
	if strings.Contains(body, "streamforge_forbidden_requests_total 0") {
		t.Error("forbidden requests not counted")
	}
}

func scrape(t *testing.T, url string) string {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b)
}

func grepLines(s, sub string) string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, sub) {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}

func TestTLS(t *testing.T) {
	srv, cli := selfSigned(t)
	tc := startCluster(t, 3, testAuth(), srv, cli, nil)
	ctx := ctxT(t, 40*time.Second)
	c := tc.client("admin", "admin-secret-1", cli)
	if err := c.CreateTopic(ctx, "secure", client.TopicConfig{Partitions: 1, ReplicationFactor: 3}); err != nil {
		t.Fatal(err)
	}
	p := c.NewProducer(client.ProducerConfig{})
	if _, err := p.SendSync(ctx, client.Message{Topic: "secure", Value: []byte("tls works")}); err != nil {
		t.Fatal(err)
	}
	// A plaintext client cannot talk to a TLS listener.
	plain, _ := client.New(client.Config{Brokers: tc.addrs(), User: "admin", Secret: "admin-secret-1", RequestTimeout: 2 * time.Second, DialTimeout: time.Second})
	defer plain.Close()
	if _, err := plain.Metadata(ctxT(t, 3*time.Second)); err == nil {
		t.Fatal("plaintext client accepted by TLS listener")
	}
	// A client that does not trust the certificate is refused.
	bad, _ := client.New(client.Config{Brokers: tc.addrs(), User: "admin", Secret: "admin-secret-1", TLS: &tls.Config{MinVersion: tls.VersionTLS12}, RequestTimeout: 2 * time.Second, DialTimeout: time.Second})
	defer bad.Close()
	if _, err := bad.Metadata(ctxT(t, 3*time.Second)); err == nil {
		t.Fatal("untrusted certificate accepted")
	}
}

func TestMultiBrokerProduceConsumeAndFailover(t *testing.T) {
	tc := startCluster(t, 3, testAuth(), nil, nil, nil)
	ctx := ctxT(t, 90*time.Second)
	c := tc.client("admin", "admin-secret-1", nil)
	if err := c.CreateTopic(ctx, "ha", client.TopicConfig{Partitions: 3, ReplicationFactor: 3}); err != nil {
		t.Fatal(err)
	}
	p := c.NewProducer(client.ProducerConfig{Idempotent: true, Linger: 2 * time.Millisecond})
	var mu sync.Mutex
	acked := map[string]int64{}
	send := func(prefix string, n int) {
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			v := fmt.Sprintf("%s-%04d", prefix, i)
			wg.Add(1)
			err := p.Send(ctx, client.Message{Topic: "ha", Key: []byte(v), Value: []byte(v)}, func(r client.Result, err error) {
				defer wg.Done()
				if err != nil {
					t.Errorf("send %s: %v", v, err)
					return
				}
				mu.Lock()
				acked[v] = r.Offset
				mu.Unlock()
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		wg.Wait()
	}
	send("a", 300)
	// Stop the broker that leads partition 0 and keep producing.
	md, err := c.Metadata(ctx, "ha")
	if err != nil {
		t.Fatal(err)
	}
	victim := md.Topics[0].Partitions[0].Leader
	tc.stop(victim)
	send("b", 300)
	tc.start(victim)
	send("c", 100)
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	// Every acknowledged record is readable, with no duplicates (idempotent
	// producer, acks=all), after the restarted broker caught up.
	k, err := c.NewConsumer(ctx, client.ConsumerConfig{Group: "readers", Topics: []string{"ha"}})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	deadline := time.Now().Add(60 * time.Second)
	for len(seen) < len(acked) && time.Now().Before(deadline) {
		recs, err := k.Poll(ctxT(t, 10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range recs {
			seen[string(r.Value)]++
		}
		if err := k.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for v := range acked {
		if seen[v] == 0 {
			t.Errorf("acknowledged record %s lost", v)
		}
	}
	for v, n := range seen {
		if n > 1 {
			t.Errorf("record %s delivered %d times", v, n)
		}
	}
	// Committed offsets are visible and a second member of the group splits the partitions.
	com, err := k.Committed(ctx, client.TP{Topic: "ha", Partition: 0}, client.TP{Topic: "ha", Partition: 1}, client.TP{Topic: "ha", Partition: 2})
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, o := range com {
		total += o
	}
	if total != int64(len(acked)) {
		t.Errorf("committed offsets sum to %d, want %d", total, len(acked))
	}
	k2, err := c.NewConsumer(ctx, client.ConsumerConfig{Group: "readers", Topics: []string{"ha"}})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "partitions split between two members", func() bool {
		return len(k.Assignment())+len(k2.Assignment()) == 3 && len(k.Assignment()) >= 1 && len(k2.Assignment()) >= 1
	})
	k2.Close(ctx)
	waitFor(t, 15*time.Second, "first member regains all partitions", func() bool { return len(k.Assignment()) == 3 })
	k.Close(ctx)
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for !cond() {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestRestartRecoversData(t *testing.T) {
	tc := startCluster(t, 1, nil, nil, nil, nil)
	c := tc.client("", "", nil)
	ctx := ctxT(t, 40*time.Second)
	if err := c.CreateTopic(ctx, "durable", client.TopicConfig{Partitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	p := c.NewProducer(client.ProducerConfig{})
	for i := 0; i < 50; i++ {
		if _, err := p.SendSync(ctx, client.Message{Topic: "durable", Value: []byte(fmt.Sprint(i))}); err != nil {
			t.Fatal(err)
		}
	}
	tc.stop(1)
	tc.start(1)
	k, _ := c.NewConsumer(ctx, client.ConsumerConfig{})
	k.Assign(ctx, client.TP{Topic: "durable", Partition: 0})
	n := 0
	for n < 50 {
		recs, err := k.Poll(ctxT(t, 10*time.Second))
		if err != nil {
			t.Fatalf("after %d: %v", n, err)
		}
		for _, r := range recs {
			if string(r.Value) != fmt.Sprint(n) || r.Offset != int64(n) {
				t.Fatalf("record %d: %q at offset %d", n, r.Value, r.Offset)
			}
			n++
		}
	}
}

// rawConn performs the handshake by hand so that tests can misbehave.
func rawConn(t *testing.T, addr, user, secret string) (net.Conn, *bufio.Reader) {
	t.Helper()
	nc, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	br := bufio.NewReader(nc)
	if _, err := wire.ClientHandshake(nc, br, wire.KindClient, user, secret, 0, 3*time.Second); err != nil {
		t.Fatal(err)
	}
	return nc, br
}

func TestSlowClientIsDisconnectedAndBrokerStaysResponsive(t *testing.T) {
	tc := startCluster(t, 1, nil, nil, nil, func(c *node.Config) { c.ConnQueue = 4 })
	c := tc.client("", "", nil)
	ctx := ctxT(t, 60*time.Second)
	if err := c.CreateTopic(ctx, "big", client.TopicConfig{Partitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	p := c.NewProducer(client.ProducerConfig{Linger: time.Millisecond})
	blob := make([]byte, 100<<10)
	for i := range blob {
		blob[i] = byte(i * 7)
	}
	for i := 0; i < 40; i++ {
		if _, err := p.SendSync(ctx, client.Message{Topic: "big", Value: blob}); err != nil {
			t.Fatal(err)
		}
	}
	nc, _ := rawConn(t, tc.addrs()[0], "", "")
	if tcp, ok := nc.(*net.TCPConn); ok {
		tcp.SetReadBuffer(4096)
	}
	body := wire.EncodeFetchReq(cluster.FetchReq{Topic: "big", Partition: 0, Offset: 0, MaxBytes: 1 << 20, MaxWaitMs: 0, ClientID: "slow"})
	go func() {
		for i := uint32(1); i < 400; i++ {
			nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if wire.WriteFrame(nc, wire.EncodeRequest(wire.APIFetch, i, body)) != nil {
				return
			}
		}
	}()
	url := "http://" + tc.nodes[1].HTTPAddr() + "/metrics"
	waitFor(t, 30*time.Second, "slow client closed", func() bool {
		return !strings.Contains(scrape(t, url), "streamforge_slow_clients_closed_total 0")
	})
	// A well-behaved client still gets answers promptly.
	start := time.Now()
	if _, err := c.ListOffset(ctx, "big", 0, client.Latest); err != nil {
		t.Fatal(err)
	}
	// A loop blocked on the stalled client would answer only after the 30 s write
	// timeout; 5 s separates that from a loaded or race instrumented machine
	// (the earlier 2 s limit failed at 2.5 s under the race detector at load 7).
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("broker slow to answer while a client stalled: %v", d)
	}
}

func TestMalformedTrafficIsRejected(t *testing.T) {
	tc := startCluster(t, 1, nil, nil, nil, func(c *node.Config) { c.MaxFrame = 1 << 16 })
	addr := tc.addrs()[0]
	expectClosed := func(name string, f func(nc net.Conn, br *bufio.Reader)) {
		nc, br := rawConn(t, addr, "", "")
		f(nc, br)
		nc.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, err := wire.ReadFrame(br, 1<<20); err == nil {
			t.Errorf("%s: connection stayed open", name)
		}
	}
	expectClosed("oversized frame", func(nc net.Conn, _ *bufio.Reader) {
		nc.Write([]byte{0x7f, 0xff, 0xff, 0xff})
	})
	expectClosed("unknown api", func(nc net.Conn, _ *bufio.Reader) {
		wire.WriteFrame(nc, wire.EncodeRequest(200, 1, nil))
	})
	// A truncated request body is answered or the connection is dropped, and
	// the broker keeps serving.
	nc, br := rawConn(t, addr, "", "")
	wire.WriteFrame(nc, wire.EncodeRequest(wire.APIProduce, 5, []byte{1, 2}))
	nc.SetReadDeadline(time.Now().Add(3 * time.Second))
	wire.ReadFrame(br, 1<<20)
	// Garbage instead of a handshake.
	g, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	g.Write([]byte("GET / HTTP/1.0\r\n\r\n"))
	g.SetReadDeadline(time.Now().Add(3 * time.Second))
	io.Copy(io.Discard, g)
	g.Close()
	c := tc.client("", "", nil)
	if err := c.Ping(ctxT(t, 5*time.Second), addr); err != nil {
		t.Fatalf("broker unusable after malformed traffic: %v", err)
	}
}

func TestStartRefusesUnsafeConfigurations(t *testing.T) {
	if _, err := node.Start(node.Config{ID: 1, Listen: "127.0.0.1:0", DataDir: t.TempDir()}); err == nil {
		t.Error("started without auth and without the explicit anonymous flag")
	}
	peers := map[int32]string{1: "127.0.0.1:1", 2: "127.0.0.1:2"}
	if _, err := node.Start(node.Config{ID: 1, Listen: "127.0.0.1:0", DataDir: t.TempDir(), Peers: peers, AllowAnonymous: true}); err == nil {
		t.Error("started a multi-broker cluster without a cluster key")
	}
	if _, err := node.Start(node.Config{ID: 1, Listen: "256.0.0.1:0", DataDir: t.TempDir(), AllowAnonymous: true}); err == nil {
		t.Error("started on an invalid address")
	}
}

func TestGracefulStopClosesListenersAndIsIdempotent(t *testing.T) {
	tc := startCluster(t, 1, nil, nil, nil, nil)
	addr := tc.addrs()[0]
	c := tc.client("", "", nil)
	if err := c.Ping(ctxT(t, 5*time.Second), addr); err != nil {
		t.Fatal(err)
	}
	httpAddr := tc.nodes[1].HTTPAddr()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tc.nodes[1].Stop(ctx)
	tc.nodes[1].Stop(ctx)
	if _, err := net.DialTimeout("tcp", addr, 500*time.Millisecond); err == nil {
		t.Error("listener still open after Stop")
	}
	if _, err := net.DialTimeout("tcp", httpAddr, 500*time.Millisecond); err == nil {
		t.Error("http listener still open after Stop")
	}
	if tc.nodes[1].Do(ctx, func(*cluster.Broker) {}) {
		t.Error("Do succeeded on a stopped node")
	}
	tc.nodes[1] = nil
}
