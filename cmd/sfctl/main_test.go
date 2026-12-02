package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"streamforge/internal/node"
	"streamforge/internal/wire"
)

func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func startBroker(t *testing.T, auth *wire.Auth) *node.Node {
	t.Helper()
	n, err := node.Start(node.Config{ID: 1, Listen: freeAddr(t), DataDir: t.TempDir(), Auth: auth, AllowAnonymous: auth == nil, TickInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, c := context.WithTimeout(context.Background(), 5*time.Second)
		n.Stop(ctx)
		c()
	})
	return n
}

func sf(t *testing.T, n *node.Node, stdin string, args ...string) (string, string, int) {
	t.Helper()
	var out, errb bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	full := append([]string{"-brokers", n.Addr(), "-timeout", "10s"}, args...)
	code := run(ctx, full, strings.NewReader(stdin), &out, &errb)
	return out.String(), errb.String(), code
}

func mustSF(t *testing.T, n *node.Node, stdin string, args ...string) string {
	t.Helper()
	// A new topic is not usable until its partition has a leader; retry briefly.
	var out, errs string
	var code int
	for i := 0; i < 50; i++ {
		out, errs, code = sf(t, n, stdin, args...)
		if code == 0 {
			return out
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("sfctl %v exit %d: %s", args, code, errs)
	return ""
}

func TestWorkflowAnonymous(t *testing.T) {
	n := startBroker(t, nil)
	mustSF(t, n, "", "topics", "create", "orders", "-partitions", "2")
	if out := mustSF(t, n, "", "topics", "list"); !strings.Contains(out, "orders") {
		t.Fatalf("list: %q", out)
	}
	if out := mustSF(t, n, "", "topics", "describe", "orders"); !strings.Contains(out, "partitions 2") {
		t.Fatalf("describe: %q", out)
	}
	if out := mustSF(t, n, "a\nb\nc\n", "produce", "-topic", "orders", "-partition", "0"); !strings.Contains(out, "produced 3 records") {
		t.Fatalf("produce: %q", out)
	}
	if out := mustSF(t, n, "k1|v1\nk2|v2\n", "produce", "-topic", "orders", "-partition", "1", "-sep", "|", "-idempotent"); !strings.Contains(out, "produced 2 records") {
		t.Fatalf("produce sep: %q", out)
	}
	out := mustSF(t, n, "", "consume", "-topic", "orders", "-partition", "0", "-n", "3", "-wait", "5s")
	if out != "a\nb\nc\n" {
		t.Fatalf("consume: %q", out)
	}
	out = mustSF(t, n, "", "consume", "-topic", "orders", "-partition", "1", "-n", "2", "-format", "json", "-wait", "5s")
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 2 {
		t.Fatalf("json lines: %q", out)
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(lines[1]), &rec); err != nil || rec["key"] != "k2" || rec["value"] != "v2" || rec["offset"].(float64) != 1 {
		t.Fatalf("json record %v err %v", rec, err)
	}
	out = mustSF(t, n, "", "consume", "-topic", "orders", "-partition", "0", "-from", "1", "-n", "2", "-wait", "5s")
	if out != "b\nc\n" {
		t.Fatalf("consume from offset: %q", out)
	}
	if out := mustSF(t, n, "", "offsets", "-topic", "orders", "-partition", "0"); !strings.Contains(out, "earliest 0 latest 3") {
		t.Fatalf("offsets: %q", out)
	}
	if out := mustSF(t, n, "", "offsets", "-topic", "orders", "-partition", "0", "-at", "latest"); !strings.Contains(out, "orders-0 3") {
		t.Fatalf("offsets at: %q", out)
	}
	// Group consumption with commit, then lag.
	out = mustSF(t, n, "", "consume", "-topic", "orders", "-group", "g1", "-n", "5", "-wait", "5s", "-commit", "-format", "json")
	if got := strings.Count(out, "\n"); got != 5 {
		t.Fatalf("group consume got %d records: %q", got, out)
	}
	if out := mustSF(t, n, "", "lag", "-group", "g1", "-topic", "orders"); !strings.Contains(out, "total") || !strings.HasSuffix(strings.TrimSpace(out), "0") {
		t.Fatalf("lag after commit: %q", out)
	}
	if out := mustSF(t, n, "x\n", "produce", "-topic", "orders", "-partition", "0", "-acks", "leader"); !strings.Contains(out, "produced 1") {
		t.Fatalf("produce leader: %q", out)
	}
	if out := mustSF(t, n, "", "lag", "-group", "g1", "-topic", "orders"); !strings.HasSuffix(strings.TrimSpace(out), "1") {
		t.Fatalf("lag after one more record: %q", out)
	}
	if out := mustSF(t, n, "", "status"); !strings.Contains(out, "broker 1") || !strings.Contains(out, "orders/0") {
		t.Fatalf("status: %q", out)
	}
	if out := mustSF(t, n, "", "ping"); !strings.Contains(out, " ok ") {
		t.Fatalf("ping: %q", out)
	}
	if out := mustSF(t, n, "", "metadata", "orders"); !strings.Contains(out, "leader 1") {
		t.Fatalf("metadata: %q", out)
	}
	if out := mustSF(t, n, "", "version"); !strings.HasPrefix(out, "sfctl") {
		t.Fatalf("version: %q", out)
	}
}

func TestBase64AndTombstoneFreeBinary(t *testing.T) {
	n := startBroker(t, nil)
	mustSF(t, n, "", "topics", "create", "bin")
	mustSF(t, n, "AAEC\n", "produce", "-topic", "bin", "-base64")
	out := mustSF(t, n, "", "consume", "-topic", "bin", "-n", "1", "-wait", "5s", "-format", "json")
	var rec map[string]any
	if err := json.Unmarshal([]byte(out), &rec); err != nil || rec["value"] != "\x00\x01\x02" {
		t.Fatalf("binary round trip: %q %v", out, err)
	}
	if _, _, code := sf(t, n, "!!!notbase64\n", "produce", "-topic", "bin", "-base64"); code == 0 {
		t.Fatal("invalid base64 accepted")
	}
}

func TestUsageErrors(t *testing.T) {
	n := startBroker(t, nil)
	cases := [][]string{
		{},
		{"frobnicate"},
		{"topics"},
		{"topics", "create"},
		{"topics", "create", "-partitions", "2"},
		{"topics", "describe"},
		{"topics", "bogus"},
		{"offsets"},
		{"produce"},
		{"produce", "-topic", "t", "-acks", "maybe"},
		{"consume"},
		{"consume", "-topic", "t", "-commit"},
		{"consume", "-topic", "t", "-format", "xml"},
		{"consume", "-topic", "t", "-from", "-4"},
		{"lag"},
		{"reassign"},
		{"reassign", "-topic", "t", "-partition", "0", "-to", "x"},
	}
	for _, c := range cases {
		_, _, code := sf(t, n, "", c...)
		if code != 2 {
			t.Errorf("sfctl %v exit %d, want 2", c, code)
		}
	}
	// Failures reported by the broker use exit code 1.
	if _, _, code := sf(t, n, "", "offsets", "-topic", "missing"); code != 1 {
		t.Errorf("unknown topic exit %d, want 1", code)
	}
}

func TestAuthAndSecretFile(t *testing.T) {
	auth := &wire.Auth{ClusterKey: "cluster-key-0123456789abc", Users: []wire.User{
		{Name: "root", Secret: "root-secret-1", Admin: true},
		{Name: "ro", Secret: "ro-secret-123", Rules: []wire.Rule{{Allow: []string{"consume"}, Resources: []string{"*"}}}},
	}}
	if err := auth.Init(); err != nil {
		t.Fatal(err)
	}
	n := startBroker(t, auth)
	dir := t.TempDir()
	rootSecret := filepath.Join(dir, "root")
	os.WriteFile(rootSecret, []byte("root-secret-1\n"), 0o600)
	roSecret := filepath.Join(dir, "ro")
	os.WriteFile(roSecret, []byte("ro-secret-123"), 0o600)

	if _, _, code := sf(t, n, "", "ping"); code == 0 {
		t.Fatal("anonymous client accepted by an authenticated broker")
	}
	if _, _, code := sf(t, n, "", "-user", "root", "-secret-file", filepath.Join(dir, "none"), "ping"); code != 2 {
		t.Fatalf("missing secret file exit %d", code)
	}
	var out string
	for i := 0; i < 50; i++ {
		var code int
		out, _, code = sf(t, n, "", "-user", "root", "-secret-file", rootSecret, "topics", "create", "secure")
		if code == 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !strings.Contains(out, "created") {
		t.Fatalf("admin create: %q", out)
	}
	if _, _, code := sf(t, n, "x\n", "-user", "ro", "-secret-file", roSecret, "produce", "-topic", "secure"); code == 0 {
		t.Fatal("read-only user could produce")
	}
	if _, _, code := sf(t, n, "", "-user", "ro", "-secret-file", roSecret, "topics", "create", "nope"); code == 0 {
		t.Fatal("read-only user could create a topic")
	}
	if _, _, code := sf(t, n, "", "-user", "root", "-secret-file", rootSecret, "status"); code != 0 {
		t.Fatalf("admin status exit %d", code)
	}
	if _, _, code := sf(t, n, "", "-user", "ro", "-secret-file", roSecret, "status"); code == 0 {
		t.Fatal("non admin read status")
	}
	t.Setenv("SF_USER", "root")
	t.Setenv("SF_SECRET", "root-secret-1")
	if _, _, code := sf(t, n, "", "ping"); code != 0 {
		t.Fatalf("credentials from the environment: exit %d", code)
	}
}

func TestParseHelpers(t *testing.T) {
	if got := splitList(" a, b ,,c"); fmt.Sprint(got) != "[a b c]" {
		t.Fatal(got)
	}
	if v, err := parseAt("latest"); err != nil || v >= 0 {
		t.Fatalf("latest %d %v", v, err)
	}
	if v, err := parseAt("1700000000000"); err != nil || v != 1700000000000 {
		t.Fatal(v, err)
	}
	if _, err := parseAt("x"); err == nil {
		t.Fatal("bad spec accepted")
	}
}

// consume -n stops in the middle of a polled batch. The records it did not print
// must not be committed: the next run of the group has to start right after the
// last record that was printed.
func TestConsumeCommitCoversOnlyPrintedRecords(t *testing.T) {
	n := startBroker(t, nil)
	mustSF(t, n, "", "topics", "create", "t", "-partitions", "1")
	var in strings.Builder
	for i := 0; i < 10; i++ {
		fmt.Fprintf(&in, "r%d\n", i)
	}
	mustSF(t, n, in.String(), "produce", "-topic", "t", "-partition", "0")
	out := mustSF(t, n, "", "consume", "-topic", "t", "-group", "g", "-n", "3", "-wait", "5s", "-commit")
	if out != "r0\nr1\nr2\n" {
		t.Fatalf("first run printed %q", out)
	}
	if out := mustSF(t, n, "", "lag", "-group", "g", "-topic", "t"); !strings.HasSuffix(strings.TrimSpace(out), "7") {
		t.Fatalf("lag after printing and committing 3 of 10 records: %q", out)
	}
	out = mustSF(t, n, "", "consume", "-topic", "t", "-group", "g", "-n", "3", "-wait", "5s", "-commit")
	if out != "r3\nr4\nr5\n" {
		t.Fatalf("second run printed %q, want the records after the ones already committed", out)
	}
}
