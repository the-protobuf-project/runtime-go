package mqtt_test

import (
	"bufio"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// The broker of the tests is a separate program (internal/broker, its own
// module) that the tests build once with go build and run as a process on 127.0.0.1.
var (
	buildOnce sync.Once
	buildDir  string
	buildErr  string
)

func TestMain(m *testing.M) {
	code := m.Run()
	if buildDir != "" {
		_ = os.RemoveAll(buildDir)
	}
	os.Exit(code)
}

// brokerBinary builds the broker once for the whole test run.
func brokerBinary(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "linkmqtt-broker")
		if err != nil {
			buildErr = err.Error()
			return
		}
		buildDir = dir
		cmd := exec.CommandContext(bg, "go", "build", "-o", filepath.Join(dir, "broker.exe"), ".")
		cmd.Dir = "internal/broker"
		cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off", "GOFLAGS=-mod=mod")
		if out, err := cmd.CombinedOutput(); err != nil {
			buildErr = err.Error() + ": " + string(out)
		}
	})
	if buildErr != "" {
		t.Fatalf("building the broker: %s", buildErr)
	}
	return filepath.Join(buildDir, "broker.exe")
}

// broker is one running broker process.
type broker struct {
	t     *testing.T
	flags []string
	addr  string
	cmd   *exec.Cmd
}

// startBroker starts a broker on a free loopback port with the given flags.
func startBroker(t *testing.T, flags ...string) *broker {
	t.Helper()
	b := &broker{t: t, flags: flags, addr: "127.0.0.1:0"}
	b.run()
	t.Cleanup(b.Kill)
	return b
}

func (b *broker) run() {
	b.t.Helper()
	cmd := exec.CommandContext(bg, brokerBinary(b.t), append([]string{"-addr", b.addr}, b.flags...)...)
	out, err := cmd.StdoutPipe()
	if err != nil {
		b.t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		b.t.Fatal(err)
	}
	line := make(chan string, 1)
	go func() {
		r := bufio.NewReader(out)
		s, _ := r.ReadString('\n')
		line <- s
		_, _ = io.Copy(io.Discard, r)
	}()
	select {
	case s := <-line:
		if _, addr, ok := strings.Cut(strings.TrimSpace(s), "LISTENING "); ok {
			b.addr, b.cmd = addr, cmd
			return
		}
		_ = cmd.Process.Kill()
		b.t.Fatalf("the broker said %q", s)
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		b.t.Fatal("the broker did not start")
	}
}

// URL is the address of the broker for WithBroker.
func (b *broker) URL() string { return "tcp://" + b.addr }

// Kill ends the process with SIGKILL, so that every connection is reset.
func (b *broker) Kill() {
	if b.cmd == nil {
		return
	}
	_ = b.cmd.Process.Signal(syscall.SIGKILL)
	_ = b.cmd.Wait()
	b.cmd = nil
}

// Restart starts a new process on the same address; it knows nothing of the old one.
func (b *broker) Restart() {
	b.t.Helper()
	b.Kill()
	for i := 0; ; i++ {
		func() {
			defer func() { recover() }()
			b.run()
		}()
		if b.cmd != nil || i > 20 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}
