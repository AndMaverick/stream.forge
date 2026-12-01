package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"streamforge/internal/node"
)

func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func writeAuth(t *testing.T) string {
	p := filepath.Join(t.TempDir(), "auth.json")
	a := map[string]any{"cluster_key": "0123456789abcdef0123", "users": []map[string]any{{"name": "admin", "secret": "admin-secret-1", "admin": true}}}
	b, _ := json.Marshal(a)
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestParsePeers(t *testing.T) {
	m, err := ParsePeers("1=a:1, 2=b:2,3=c:3")
	if err != nil || len(m) != 3 || m[2] != "b:2" {
		t.Fatalf("%v %v", m, err)
	}
	if m, err := ParsePeers(""); err != nil || len(m) != 0 {
		t.Fatalf("empty: %v %v", m, err)
	}
	for _, bad := range []string{"1", "x=a:1", "0=a:1", "-1=a:1", "1=", "1=a:1,1=b:2"} {
		if _, err := ParsePeers(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestRefusals(t *testing.T) {
	dir := t.TempDir()
	auth := writeAuth(t)
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"no id", []string{"-data", dir, "-insecure-anonymous"}, "-id"},
		{"no data", []string{"-id", "1", "-insecure-anonymous"}, "-data"},
		{"no auth", []string{"-id", "1", "-data", dir}, "without authentication"},
		{"both", []string{"-id", "1", "-data", dir, "-auth-file", auth, "-insecure-anonymous"}, "mutually exclusive"},
		{"peers without self", []string{"-id", "1", "-data", dir, "-auth-file", auth, "-peers", "2=a:1,3=b:1"}, "must include this broker"},
		{"bad peers", []string{"-id", "1", "-data", dir, "-auth-file", auth, "-peers", "junk"}, "id=host:port"},
		{"bad level", []string{"-id", "1", "-data", dir, "-auth-file", auth, "-log-level", "loud"}, "-log-level"},
		{"bad format", []string{"-id", "1", "-data", dir, "-auth-file", auth, "-log-format", "xml"}, "-log-format"},
		{"missing auth file", []string{"-id", "1", "-data", dir, "-auth-file", "/nonexistent"}, "no such file"},
		{"tls half", []string{"-id", "1", "-data", dir, "-auth-file", auth, "-tls-cert", "x"}, "tls"},
		{"tls ca alone", []string{"-id", "1", "-data", dir, "-auth-file", auth, "-tls-ca", "x"}, "need -tls-cert"},
		{"unknown flag", []string{"-bogus"}, "flag provided but not defined"},
	}
	for _, c := range cases {
		var out, errb bytes.Buffer
		code := run(c.args, &out, &errb, make(chan os.Signal), nil)
		if code != 2 || !strings.Contains(errb.String(), c.want) {
			t.Errorf("%s: exit %d, stderr %q (want 2 and %q)", c.name, code, errb.String(), c.want)
		}
	}
	// A multi broker cluster needs authentication even in anonymous mode.
	var out, errb bytes.Buffer
	a1, a2 := freeAddr(t), freeAddr(t)
	code := run([]string{"-id", "1", "-data", dir, "-insecure-anonymous", "-listen", a1, "-peers", "1=" + a1 + ",2=" + a2}, &out, &errb, make(chan os.Signal), nil)
	if code != 1 || !strings.Contains(errb.String(), "cluster key") {
		t.Errorf("anonymous multi broker: exit %d %q", code, errb.String())
	}
}

func TestVersionAndHelp(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run([]string{"-version"}, &out, &errb, nil, nil); code != 0 || !strings.HasPrefix(out.String(), "streamforged") {
		t.Fatalf("version: %d %q", code, out.String())
	}
	if code := run([]string{"-h"}, &out, &errb, nil, nil); code != 0 {
		t.Fatalf("help exit %d", code)
	}
}

func TestRunStartsServesAndStopsOnSignal(t *testing.T) {
	var out, errb bytes.Buffer
	sig := make(chan os.Signal, 1)
	started := make(chan *node.Node, 1)
	done := make(chan int, 1)
	listen, httpA := freeAddr(t), freeAddr(t)
	go func() {
		done <- run([]string{"-id", "1", "-data", t.TempDir(), "-auth-file", writeAuth(t), "-listen", listen, "-http", httpA, "-tick", "20ms", "-log-format", "text"}, &out, &errb, sig, started)
	}()
	var n *node.Node
	select {
	case n = <-started:
	case <-time.After(10 * time.Second):
		t.Fatalf("did not start: %s", errb.String())
	}
	resp, err := http.Get("http://" + n.HTTPAddr() + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(b), "ok") {
		t.Fatalf("healthz %d %q", resp.StatusCode, b)
	}
	sig <- syscall.SIGTERM
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("exit %d: %s", code, errb.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("did not stop on SIGTERM")
	}
	if !strings.Contains(errb.String(), "broker stopped") {
		t.Fatalf("no graceful stop logged: %s", errb.String())
	}
	if _, err := http.Get("http://" + n.HTTPAddr() + "/healthz"); err == nil {
		t.Fatal("http still serving after stop")
	}
}

func TestEnvironmentConfiguration(t *testing.T) {
	t.Setenv("SF_ID", "1")
	t.Setenv("SF_DATA", t.TempDir())
	t.Setenv("SF_INSECURE_ANONYMOUS", "true")
	t.Setenv("SF_LISTEN", freeAddr(t))
	t.Setenv("SF_TICK", "20ms")
	var out, errb bytes.Buffer
	sig := make(chan os.Signal, 1)
	started := make(chan *node.Node, 1)
	done := make(chan int, 1)
	go func() { done <- run(nil, &out, &errb, sig, started) }()
	select {
	case n := <-started:
		if n.ID() != 1 {
			t.Fatal("id from environment ignored")
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("did not start: %s", errb.String())
	}
	if !strings.Contains(errb.String(), "WITHOUT authentication") {
		t.Fatal("anonymous mode not warned about")
	}
	sig <- syscall.SIGINT
	if code := <-done; code != 0 {
		t.Fatalf("exit %d", code)
	}
	_ = fmt.Sprint
}
