package starter_test

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// proc is a program of the test with the lines it printed.
type proc struct {
	cmd   *exec.Cmd
	mu    sync.Mutex
	lines []string
	done  chan struct{}
	err   error
}

// start runs a program and collects its lines (stdout and stderr) until it ends.
func start(t *testing.T, name string, args ...string) *proc {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), name, args...)
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &proc{cmd: cmd, done: make(chan struct{})}
	go func() {
		sc := bufio.NewScanner(pipe)
		for sc.Scan() {
			p.mu.Lock()
			p.lines = append(p.lines, sc.Text())
			p.mu.Unlock()
		}
		p.err = cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	return p
}

// seen reports whether a line equals or begins with want.
func (p *proc) seen(want string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, l := range p.lines {
		if strings.HasPrefix(l, want) {
			return true
		}
	}
	return false
}

// waitFor waits until a line begins with want, or the program ends, or d passes.
func (p *proc) waitFor(t *testing.T, want string, d time.Duration) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if p.seen(want) {
			return
		}
		select {
		case <-p.done:
			if p.seen(want) {
				return
			}
			t.Fatalf("the program ended before it said %q: %v\n%s", want, p.err, p.text())
		default:
		}
	}
	t.Fatalf("no line %q in %v\n%s", want, d, p.text())
}

func (p *proc) text() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return strings.Join(p.lines, "\n")
}

// build compiles a program of a module into dir, with the toolchain of the test and no network.
func build(t *testing.T, dir, out, pkg, module string) string {
	t.Helper()
	exe := filepath.Join(dir, out+".exe") // Windows starts no program without it; elsewhere it is a name like another
	cmd := exec.CommandContext(context.Background(), "go", "build", "-o", exe, pkg)
	cmd.Dir = module
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off", "GOFLAGS=-mod=mod")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %s: %v\n%s", pkg, err, b)
	}
	return exe
}

// TestStarterOverMQTT builds the test broker of link/mqtt, starts it on 127.0.0.1, and
// runs the host program against the device program through it with the command
// lines of the README: all eight phases, and the same table on both ends.
func TestStarterOverMQTT(t *testing.T) {
	overMQTT(t, nil, "host: all 8 phases passed", func(*testing.T, *proc, *proc) {})
}

// TestBoundsOverMQTT is the same with "-case bounds": the programs, not the packages, run the case of the README.
func TestBoundsOverMQTT(t *testing.T) {
	overMQTT(t, []string{"-case", "bounds"}, "host: bounds passed", func(t *testing.T, h, d *proc) {
		for end := time.Now().Add(3 * time.Second); strings.Count(d.text(), "refused ReplayReadings") < 3 && time.Now().Before(end); { // the pipe may lag
			time.Sleep(10 * time.Millisecond)
		}
		checkBounds(t, strings.Split(h.text(), "\n"), strings.Split(d.text(), "\n"))
	})
}

// overMQTT runs the device and then the host (with the extra switches) through the broker, expects the host to end 0
// with the line pass, the same table at both ends, and a device that stops on a signal; check sees both transcripts.
func overMQTT(t *testing.T, extra []string, pass string, check func(*testing.T, *proc, *proc)) {
	t.Helper()
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("no go tool to build the programs")
	}
	dir := t.TempDir()
	broker := build(t, dir, "broker", ".", "../../mqtt/internal/broker")
	hostExe := build(t, dir, "starter_host", "./cmd/starter_host", ".")
	deviceExe := build(t, dir, "starter_device", "./cmd/starter_device", ".")

	b := start(t, broker, "-addr", "127.0.0.1:0")
	var addr string
	for end := time.Now().Add(10 * time.Second); addr == "" && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		b.mu.Lock()
		for _, l := range b.lines {
			if a, ok := strings.CutPrefix(l, "LISTENING "); ok {
				addr = a
			}
		}
		b.mu.Unlock()
	}
	if addr == "" {
		t.Fatalf("the broker did not say where it listens:\n%s", b.text())
	}
	t.Cleanup(func() { _ = b.cmd.Process.Signal(syscall.SIGKILL) })
	url := "tcp://" + addr

	d := start(t, deviceExe, "-mqtt", url, "-prefix", "tpp/link", "-device", "thermo-001")
	d.waitFor(t, "device: listening", 20*time.Second)
	h := start(t, hostExe, append(extra, "-mqtt", url, "-prefix", "tpp/link", "-device", "thermo-001")...)
	select {
	case <-h.done:
	case <-time.After(60 * time.Second):
		t.Fatalf("the host did not end:\n%s", h.text())
	}
	if h.err != nil || !h.seen(pass) {
		t.Fatalf("the host: %v\n%s\n--- device\n%s", h.err, h.text(), d.text())
	}
	d.waitFor(t, "device: session open", time.Second)
	table := strings.TrimPrefix(firstWith(h, "host: table: "), "host: ")
	if table == "" || !d.seen("device: "+table) {
		t.Fatalf("the tables differ: host %q, device lines\n%s", table, d.text())
	}
	check(t, h, d)
	if runtime.GOOS == "windows" { // it has no signal that one program can send to another: the device ends without its last line
		_ = d.cmd.Process.Kill()
		<-d.done
		return
	}
	_ = d.cmd.Process.Signal(syscall.SIGTERM)
	d.waitFor(t, "device: stopped", 10*time.Second)
	<-d.done
	if d.err != nil {
		t.Fatalf("the device ended with %v", d.err)
	}
}

// firstWith returns the first line of p that begins with prefix.
func firstWith(p *proc, prefix string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, l := range p.lines {
		if strings.HasPrefix(l, prefix) {
			return l
		}
	}
	return ""
}
