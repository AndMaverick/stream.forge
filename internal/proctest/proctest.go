// Package proctest runs real streamforged processes as a cluster for the
// end-to-end tests and the benchmark harness: separate OS processes with their
// own data directories, killed with SIGKILL and restarted over the same data.
package proctest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"streamforge/client"
)

// Admin credentials of every cluster started here.
const (
	User   = "admin"
	Secret = "admin-secret-for-e2e"
)

var (
	buildOnce sync.Once
	buildBin  string
	buildErr  error
)

// ModuleRoot finds the directory holding go.mod, searching upward from the
// working directory.
func ModuleRoot() (string, error) {
	d, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(d, "go.mod")); err == nil {
			return d, nil
		}
		p := filepath.Dir(d)
		if p == d {
			return "", errors.New("proctest: go.mod not found above the working directory")
		}
		d = p
	}
}

// Binary builds cmd/streamforged once per process and returns its path. The
// binary is built with the race detector when race is true.
func Binary(race bool) (string, error) {
	if race {
		return build("streamforged-race", true)
	}
	buildOnce.Do(func() { buildBin, buildErr = build("streamforged", false) })
	return buildBin, buildErr
}

func build(name string, race bool) (string, error) {
	root, err := ModuleRoot()
	if err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp("", "sf-bin-")
	if err != nil {
		return "", err
	}
	out := filepath.Join(dir, name)
	args := []string{"build"}
	if race {
		args = append(args, "-race")
	}
	args = append(args, "-o", out, "./cmd/streamforged")
	cmd := exec.Command("go", args...)
	cmd.Dir = root
	if b, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("go build: %v\n%s", err, b)
	}
	return out, nil
}

// Proc is one broker process.
type Proc struct {
	ID       int32
	Addr     string
	HTTPAddr string
	DataDir  string
	LogFile  string

	cmd  *exec.Cmd
	done chan struct{}
	log  *os.File
}

// Cluster is a set of broker processes.
type Cluster struct {
	Dir     string
	Bin     string
	Brokers []*Proc
	Extra   []string // additional streamforged flags
	auth    string
}

// Start launches n brokers and waits until all are ready.
func Start(bin string, n int, extra ...string) (*Cluster, error) {
	dir, err := os.MkdirTemp("", "sf-cluster-")
	if err != nil {
		return nil, err
	}
	c := &Cluster{Dir: dir, Bin: bin, Extra: extra, auth: filepath.Join(dir, "auth.json")}
	a, _ := json.Marshal(map[string]any{
		"cluster_key": "e2e-cluster-key-0123456789",
		"users":       []map[string]any{{"name": User, "secret": Secret, "admin": true}},
	})
	if err := os.WriteFile(c.auth, a, 0o600); err != nil {
		return nil, err
	}
	addrs, err := freeAddrs(2 * n)
	if err != nil {
		return nil, err
	}
	for i := 0; i < n; i++ {
		id := int32(i + 1)
		c.Brokers = append(c.Brokers, &Proc{ID: id, Addr: addrs[i], HTTPAddr: addrs[n+i],
			DataDir: filepath.Join(dir, fmt.Sprintf("b%d", id)), LogFile: filepath.Join(dir, fmt.Sprintf("b%d.log", id))})
	}
	for _, p := range c.Brokers {
		if err := c.launch(p); err != nil {
			c.Close()
			return nil, err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.WaitReady(ctx); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func freeAddrs(n int) ([]string, error) {
	var ls []net.Listener
	var out []string
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		ls = append(ls, l)
		out = append(out, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	return out, nil
}

func (c *Cluster) peers() string {
	var parts []string
	for _, p := range c.Brokers {
		parts = append(parts, fmt.Sprintf("%d=%s", p.ID, p.Addr))
	}
	return strings.Join(parts, ",")
}

func (c *Cluster) launch(p *Proc) error {
	lf, err := os.OpenFile(p.LogFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	args := []string{"-id", fmt.Sprint(p.ID), "-listen", p.Addr, "-http", p.HTTPAddr, "-data", p.DataDir,
		"-peers", c.peers(), "-auth-file", c.auth, "-tick", "20ms", "-log-format", "text"}
	args = append(args, c.Extra...)
	cmd := exec.Command(c.Bin, args...)
	cmd.Stdout, cmd.Stderr = lf, lf
	if err := cmd.Start(); err != nil {
		lf.Close()
		return err
	}
	p.cmd, p.log, p.done = cmd, lf, make(chan struct{})
	go func() {
		cmd.Wait()
		close(p.done)
	}()
	return nil
}

// Alive reports whether the process is running.
func (p *Proc) Alive() bool {
	if p.done == nil {
		return false
	}
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

// Kill sends SIGKILL and waits for the process to disappear.
func (c *Cluster) Kill(id int32) error {
	p := c.proc(id)
	if p == nil || !p.Alive() {
		return fmt.Errorf("broker %d is not running", id)
	}
	if err := p.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		return err
	}
	<-p.done
	p.log.Close()
	return nil
}

// Term sends SIGTERM (graceful stop) and waits up to timeout.
func (c *Cluster) Term(id int32, timeout time.Duration) error {
	p := c.proc(id)
	if p == nil || !p.Alive() {
		return fmt.Errorf("broker %d is not running", id)
	}
	p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.done:
		p.log.Close()
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("broker %d did not stop within %s", id, timeout)
	}
}

// Restart starts a stopped broker over its existing data directory.
func (c *Cluster) Restart(id int32) error {
	p := c.proc(id)
	if p == nil {
		return fmt.Errorf("no broker %d", id)
	}
	if p.Alive() {
		return fmt.Errorf("broker %d is running", id)
	}
	return c.launch(p)
}

func (c *Cluster) proc(id int32) *Proc {
	for _, p := range c.Brokers {
		if p.ID == id {
			return p
		}
	}
	return nil
}

// Addrs lists the client addresses of all brokers.
func (c *Cluster) Addrs() []string {
	var out []string
	for _, p := range c.Brokers {
		out = append(out, p.Addr)
	}
	return out
}

// Client returns an administrator client for the cluster.
func (c *Cluster) Client() (*client.Client, error) {
	return client.New(client.Config{Brokers: c.Addrs(), User: User, Secret: Secret, RequestTimeout: 10 * time.Second})
}

// WaitReady waits until every running broker answers /readyz with 200.
func (c *Cluster) WaitReady(ctx context.Context) error {
	for _, p := range c.Brokers {
		if !p.Alive() {
			continue
		}
		for {
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("broker %d not ready: %w\n%s", p.ID, err, c.Tail(p.ID))
			}
			if !p.Alive() {
				return fmt.Errorf("broker %d exited during startup\n%s", p.ID, c.Tail(p.ID))
			}
			resp, err := http.Get("http://" + p.HTTPAddr + "/readyz")
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode == 200 {
					break
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	return nil
}

// Tail returns the end of a broker's log file for failure messages.
func (c *Cluster) Tail(id int32) string {
	p := c.proc(id)
	if p == nil {
		return ""
	}
	b, err := os.ReadFile(p.LogFile)
	if err != nil {
		return err.Error()
	}
	if len(b) > 4000 {
		b = b[len(b)-4000:]
	}
	return fmt.Sprintf("--- broker %d log tail ---\n%s", id, b)
}

// LeaderOf returns the leader broker id of a partition according to the
// cluster metadata, or 0 when there is none.
func (c *Cluster) LeaderOf(ctx context.Context, cl *client.Client, topic string, part int32) (int32, error) {
	md, err := cl.Metadata(ctx, topic)
	if err != nil {
		return 0, err
	}
	for _, t := range md.Topics {
		if t.Name == topic {
			for _, p := range t.Partitions {
				if p.ID == part {
					return p.Leader, nil
				}
			}
		}
	}
	return 0, nil
}

// Close kills every process and removes the data. Failed runs keep the
// directory when keep is true.
func (c *Cluster) Close() {
	for _, p := range c.Brokers {
		if p.Alive() {
			p.cmd.Process.Signal(syscall.SIGKILL)
			<-p.done
			p.log.Close()
		}
	}
	os.RemoveAll(c.Dir)
}
