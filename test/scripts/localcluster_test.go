// Package scripts tests the shell tools in tools/. localcluster.sh must report a
// cluster as ready only when every broker answered its readiness check, and must
// fail, loudly and without leaving brokers behind, in every other case.
// measure.sh must exit nonzero whenever go test does.
package scripts

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func script(t *testing.T) string {
	t.Helper()
	p, err := filepath.Abs("../../tools/localcluster.sh")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); err != nil {
		t.Fatal(err)
	}
	return p
}

func need(t *testing.T, tools ...string) {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("uses /proc")
	}
	for _, x := range append([]string{"bash"}, tools...) {
		if _, err := exec.LookPath(x); err != nil {
			t.Skipf("%s not installed", x)
		}
	}
}

// portBase finds a base such that base+1..3 and base+101..103 are free.
func portBase(t *testing.T) int {
	t.Helper()
	for try := 0; try < 50; try++ {
		base := 20000 + (os.Getpid()*37+try*211)%30000
		var ls []net.Listener
		ok := true
		for _, d := range []int{1, 2, 3, 101, 102, 103} {
			l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", base+d))
			if err != nil {
				ok = false
				break
			}
			ls = append(ls, l)
		}
		for _, l := range ls {
			l.Close()
		}
		if ok {
			return base
		}
	}
	t.Fatal("no free port range")
	return 0
}

type run struct {
	out, err string
	code     int
}

func (r run) String() string {
	return fmt.Sprintf("exit %d\nstdout:\n%s\nstderr:\n%s", r.code, r.out, r.err)
}

func runScript(t *testing.T, env []string, args ...string) run {
	t.Helper()
	cmd := exec.Command("bash", append([]string{script(t)}, args...)...)
	cmd.Env = append(os.Environ(), env...)
	var o, e bytes.Buffer
	cmd.Stdout, cmd.Stderr = &o, &e
	done := make(chan error, 1)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		code := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				code = ee.ExitCode()
			} else {
				t.Fatal(err)
			}
		}
		return run{o.String(), e.String(), code}
	case <-time.After(3 * time.Minute):
		cmd.Process.Kill()
		t.Fatalf("script %v did not finish", args)
		return run{}
	}
}

func running(pid int) bool {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	s := string(b)
	i := strings.LastIndexByte(s, ')')
	return i >= 0 && i+2 < len(s) && s[i+2] != 'Z'
}

// fakes builds a directory with a stand-in "go" that installs a fake broker
// binary (its body comes from daemon) and a stand-in "curl" (its body from
// curl). Each fake broker appends its pid to the returned log file.
type fakes struct {
	bin, pids string
}

func newFakes(t *testing.T, daemon, curl string) fakes {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	write("go", `out=
while [ $# -gt 0 ]; do if [ "$1" = -o ]; then out=$2; fi; shift; done
[ -n "$out" ] || exit 1
printf '#!/bin/sh\necho $$ >> "$FAKE_PIDS"\n%s\n' "$FAKE_DAEMON" > "$out"
chmod +x "$out"`)
	write("curl", curl)
	f := fakes{bin: bin, pids: filepath.Join(dir, "pids")}
	t.Cleanup(func() { // never leave a fake broker behind, whatever the script did
		for _, pid := range f.list() {
			syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	t.Setenv("FAKE_DAEMON", daemon)
	return f
}

func (f fakes) list() []int {
	b, _ := os.ReadFile(f.pids)
	var out []int
	for _, s := range strings.Fields(string(b)) {
		if n, err := strconv.Atoi(s); err == nil {
			out = append(out, n)
		}
	}
	return out
}

func (f fakes) env(t *testing.T, extra ...string) []string {
	return append([]string{
		"PATH=" + f.bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"FAKE_PIDS=" + f.pids,
		"DIR=" + t.TempDir(),
		"PORT_BASE=" + strconv.Itoa(portBase(t)),
		"READY_TIMEOUT=2",
		"STOP_TIMEOUT=5",
	}, extra...)
}

func assertNotReady(t *testing.T, r run, f fakes) {
	t.Helper()
	if r.code == 0 {
		t.Fatalf("the script succeeded although readiness never held:\n%s", r)
	}
	if strings.Contains(r.out, "cluster ready") || strings.Contains(r.out, "export SF_BROKERS") {
		t.Fatalf("the script announced readiness although readiness never held:\n%s", r)
	}
	for _, pid := range f.list() {
		if running(pid) {
			t.Fatalf("broker process %d still running after a failed start:\n%s", pid, r)
		}
	}
}

func TestStartFailsWhenNoBrokerBecomesReady(t *testing.T) {
	need(t)
	f := newFakes(t, "exec sleep 300", "exit 22")
	r := runScript(t, f.env(t), "start")
	assertNotReady(t, r, f)
	if !strings.Contains(r.err, "not ready") {
		t.Fatalf("the failure was not explained:\n%s", r)
	}
	if len(f.list()) != 3 {
		t.Fatalf("expected the script to have started 3 brokers, saw %v", f.list())
	}
}

func TestStartFailsWhenOnlySomeBrokersBecomeReady(t *testing.T) {
	need(t)
	// Brokers 1 and 2 answer, broker 3 never does.
	f := newFakes(t, "exec sleep 300", `case "$*" in *:$((PORT_BASE + 101))/* | *:$((PORT_BASE + 102))/*) exit 0;; esac; exit 22`)
	r := runScript(t, f.env(t), "start")
	assertNotReady(t, r, f)
	if !strings.Contains(r.err, "broker 3") {
		t.Fatalf("the failure should name broker 3:\n%s", r)
	}
}

func TestStartFailsFastWhenABrokerExits(t *testing.T) {
	need(t)
	f := newFakes(t, "echo boom >&2; exit 3", "exit 22")
	began := time.Now()
	r := runScript(t, f.env(t, "READY_TIMEOUT=60"), "start")
	assertNotReady(t, r, f)
	if !strings.Contains(r.err, "exited") {
		t.Fatalf("the failure should say the broker exited:\n%s", r)
	}
	if time.Since(began) > 30*time.Second {
		t.Fatalf("an exited broker should fail the start at once, took %v", time.Since(began))
	}
}

func TestStartRefusesAPortInUse(t *testing.T) {
	need(t)
	f := newFakes(t, "exec sleep 300", "exit 0") // curl would claim every broker is ready
	env := f.env(t)
	base := 0
	for _, e := range env {
		if v, ok := strings.CutPrefix(e, "PORT_BASE="); ok {
			base, _ = strconv.Atoi(v)
		}
	}
	l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", base+2))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	r := runScript(t, env, "start")
	if r.code == 0 || strings.Contains(r.out, "cluster ready") {
		t.Fatalf("started on top of a busy port:\n%s", r)
	}
	if len(f.list()) != 0 {
		t.Fatalf("brokers were launched although a port was busy: %v", f.list())
	}
}

func TestUpFailsWhenBrokerDoesNotBecomeReady(t *testing.T) {
	need(t)
	f := newFakes(t, "exec sleep 300", "exit 0")
	env := f.env(t)
	if r := runScript(t, env, "start"); r.code != 0 {
		t.Fatalf("start with answering brokers should succeed:\n%s", r)
	}
	if r := runScript(t, env, "kill", "2"); r.code != 0 {
		t.Fatalf("kill:\n%s", r)
	}
	// Brokers now never answer.
	if err := os.WriteFile(filepath.Join(f.bin, "curl"), []byte("#!/bin/sh\nexit 22\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	r := runScript(t, env, "up", "2")
	if r.code == 0 || strings.Contains(r.out, "ready") {
		t.Fatalf("up reported a broker that never answered as ready:\n%s", r)
	}
	if r := runScript(t, env, "clean"); r.code != 0 {
		t.Fatalf("clean:\n%s", r)
	}
	for _, pid := range f.list() {
		if running(pid) {
			t.Fatalf("broker process %d survived clean", pid)
		}
	}
}

// TestReadmeThreeBrokerQuickStart follows the README's three broker walk
// through with real broker processes: start, produce, SIGKILL a broker, produce
// again, restart it, consume everything with a group, read the lag, clean.
func TestReadmeThreeBrokerQuickStart(t *testing.T) {
	need(t, "go", "curl")
	if testing.Short() {
		t.Skip("starts real brokers")
	}
	dir := t.TempDir()
	base := portBase(t)
	env := []string{"DIR=" + dir, "PORT_BASE=" + strconv.Itoa(base)}
	t.Cleanup(func() { runScript(t, env, "clean") })
	r := runScript(t, env, "start")
	if r.code != 0 || !strings.Contains(r.out, "cluster ready") {
		t.Fatalf("start:\n%s", r)
	}
	brokers := fmt.Sprintf("127.0.0.1:%d,127.0.0.1:%d,127.0.0.1:%d", base+1, base+2, base+3)
	if !strings.Contains(r.out, "SF_BROKERS="+brokers) {
		t.Fatalf("the printed SF_BROKERS does not match the ports in use:\n%s", r)
	}
	sfctl := func(stdin string, args ...string) (string, error) {
		cmd := exec.Command(filepath.Join(dir, "bin", "sfctl"), args...)
		cmd.Env = append(os.Environ(), "SF_BROKERS="+brokers, "SF_USER=admin", "SF_SECRET=local-admin-secret")
		cmd.Stdin = strings.NewReader(stdin)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	must := func(stdin string, args ...string) string {
		t.Helper()
		out, err := sfctl(stdin, args...)
		if err != nil {
			t.Fatalf("sfctl %v: %v\n%s", args, err, out)
		}
		return out
	}
	seq := func(from, to int) string {
		var sb strings.Builder
		for i := from; i <= to; i++ {
			fmt.Fprintln(&sb, i)
		}
		return sb.String()
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		out, err := sfctl("", "topics", "create", "orders", "-partitions", "3", "-rf", "3")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("create topic: %v\n%s", err, out)
		}
		time.Sleep(200 * time.Millisecond)
	}
	must(seq(1, 1000), "produce", "-topic", "orders", "-idempotent")
	if r := runScript(t, env, "kill", "1"); r.code != 0 {
		t.Fatalf("kill 1:\n%s", r)
	}
	must(seq(1001, 2000), "produce", "-topic", "orders", "-idempotent")
	if r := runScript(t, env, "up", "1"); r.code != 0 || !strings.Contains(r.out, "ready") {
		t.Fatalf("up 1:\n%s", r)
	}
	out := must("", "consume", "-topic", "orders", "-group", "g1", "-n", "2000", "-wait", "5s", "-commit")
	got := map[string]int{}
	for _, l := range strings.Split(strings.TrimSpace(out), "\n") {
		got[strings.TrimSpace(l)]++
	}
	for i := 1; i <= 2000; i++ {
		if got[strconv.Itoa(i)] != 1 {
			t.Fatalf("record %d consumed %d times (output has %d lines)", i, got[strconv.Itoa(i)], len(strings.Split(out, "\n")))
		}
	}
	must("", "lag", "-group", "g1", "-topic", "orders")
	if r := runScript(t, env, "stop"); r.code != 0 {
		t.Fatalf("stop:\n%s", r)
	}
}

// measure.sh decides its exit status from the exit status of go test, not from
// whether the output happens to contain a FAIL line. The stand-in go below fails
// a test run the way a bad flag or a go.mod problem does: nonzero, no FAIL line.
func TestMeasureFailsWhenGoTestFailsWithoutAFailLine(t *testing.T) {
	need(t)
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	fake := "#!/bin/sh\ncase \"$1\" in test) echo 'go: updates to go.mod needed'; exit 1;; esac\nexit 0\n"
	if err := os.WriteFile(filepath.Join(bin, "go"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	p, err := filepath.Abs("../../tools/measure.sh")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", p)
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "MEASURE_OUT="+filepath.Join(dir, "out"))
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("measure.sh exited 0 although go test failed:\n%s", out)
	}
}

// `docker compose run sfctl <args>` replaces the service's command, so the
// credentials must be in the entrypoint or the documented example runs
// unauthenticated. Docker is not available in the test environment; this checks
// the file text only.
func TestComposeKeepsSfctlCredentialsOutOfTheCommand(t *testing.T) {
	b, err := os.ReadFile("../../docker-compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	text := string(b)
	i := strings.Index(text, "\n  sfctl:")
	if i < 0 {
		t.Fatal("no sfctl service")
	}
	svc := text[i:]
	if !strings.Contains(svc, `entrypoint: ["/usr/local/bin/sfctl", "-secret-file", "/secrets/admin.secret"]`) {
		t.Fatal("the sfctl service must pass -secret-file in its entrypoint")
	}
	if strings.Contains(svc, `command: ["-secret-file"`) {
		t.Fatal("-secret-file in command is lost when the command is overridden")
	}
}
