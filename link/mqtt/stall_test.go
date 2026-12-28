package mqtt_test

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/stall"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

// envInt reads a number from the environment, or def.
func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

// cprog runs a C or C++ program of link#22 and keeps its output lines.
type cprog struct {
	mu    sync.Mutex
	lines []string
	done  chan struct{}
}

func runC(t *testing.T, args ...string) *cprog {
	t.Helper()
	cmd := exec.Command(args[0], args[1:]...)
	out, _ := cmd.StdoutPipe()
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &cprog{done: make(chan struct{})}
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			p.mu.Lock()
			p.lines = append(p.lines, sc.Text())
			p.mu.Unlock()
		}
		_ = cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	return p
}

// traceArg is the argument that makes a C++ program print its time line, when a trace file was asked for.
func traceArg(path string) []string {
	if path == "" {
		return nil
	}
	return []string{"trace"}
}

func (p *cprog) all() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.lines...)
}

// TestStallRun is the measurement of link#22: STALL_CALLS calls in a row from the
// host while the device publishes an acknowledged reading every STALL_PERIOD_MS
// (0: none); the ack timeout is STALL_ACK_MS (400, the default of the spec). With
// STALL_CDEV (the program gs1 of the scratch) the device is that C++ program, with
// STALL_CHOST the host is. STALL_TRACE names a file for the time line of every
// MQTT packet on both legs. It is skipped unless STALL_CALLS is set.
func TestStallRun(t *testing.T) {
	n := envInt("STALL_CALLS", 0)
	if n == 0 {
		t.Skip("STALL_CALLS is not set")
	}
	period := time.Duration(envInt("STALL_PERIOD_MS", 250)) * time.Millisecond
	ack := time.Duration(envInt("STALL_ACK_MS", 400)) * time.Millisecond
	cfg := stall.Config(ack)
	if os.Getenv("STALL_RIG") != "" {
		cfg = stall.RigConfig(ack)
	}
	cdev, chost, path := os.Getenv("STALL_CDEV"), os.Getenv("STALL_CHOST"), os.Getenv("STALL_TRACE")
	b := startBroker(t)
	tr := newTracer()
	url := func(leg string) string {
		if path == "" {
			return b.URL()
		}
		return newProxy(t, b.addr, tr.tap(leg)).URL()
	}
	hostURL, devURL := url("HST"), url("DEV")
	var cp *cprog
	t.Cleanup(func() { // the time line of both legs and the lines of the C++ program, also after a failure
		if path == "" {
			return
		}
		var extra []string
		if cp != nil {
			for _, l := range cp.all() {
				if !strings.HasPrefix(l, "ROW ") && !strings.HasPrefix(l, "SLOW ") && !strings.HasPrefix(l, "DEVICE ") {
					extra = append(extra, l)
				}
			}
		}
		tr.write(t, path, extra...)
	})
	pair := "go-host/go-device"
	var host, dev link.Link
	if chost == "" {
		hs, err := mqtt.Listen(bg, cfg, mqtt.WithBroker(hostURL))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = hs.Close() })
		if cdev != "" {
			pair = "go-host/c++-device"
			args := []string{cdev, "device", strings.TrimPrefix(devURL, "tcp://"), "dev-001", "300", strconv.Itoa(int(period.Milliseconds()))}
			if strings.Contains(cdev, "gs2") { // the thermometer: its interval comes with the calls
				args = []string{cdev, strings.TrimPrefix(devURL, "tcp://"), "dev-001", "300"}
			}
			cp = runC(t, append(args, traceArg(path)...)...)
		} else if dev, err = mqtt.Connect(bg, cfg, mqtt.WithBroker(devURL), mqtt.WithDeviceID("dev-001")); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(bg, 30*time.Second)
		defer cancel()
		if host, _, err = hs.Accept(ctx); err != nil {
			t.Fatal(err)
		}
		if err = host.WaitOpen(ctx); err != nil {
			t.Fatal(err)
		}
		r, err := stall.Run(bg, pair+"/mqtt", host, dev, n, period)
		if err != nil {
			t.Fatal(err)
		}
		t.Log("ROW " + r.String())
		for _, s := range r.Slow[:min(len(r.Slow), 12)] {
			t.Logf("SLOW call %d began at %v took %v", s.N, s.At, s.Took)
		}
		if r.Over100 > 0 {
			t.Errorf("%d of %d calls took more than 100 ms (the longest %v): no timer of Link may be waited for", r.Over100, n, r.Max)
		}
	} else {
		pair = "c++-host/go-device"
		d, err := mqtt.Connect(bg, cfg, mqtt.WithBroker(devURL), mqtt.WithDeviceID("dev-001"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = d.Close() })
		stop, err := stall.Device(bg, d, period)
		if err != nil {
			t.Fatal(err)
		}
		defer stop()
		args := []string{chost, "host", strings.TrimPrefix(hostURL, "tcp://"), strconv.Itoa(n)}
		if strings.Contains(chost, "gs3") { // the thermometer app: SetInterval(period) is the call, 1 h for no readings
			args = []string{chost, strings.TrimPrefix(hostURL, "tcp://"), strconv.Itoa(n), strconv.Itoa(max(int(period.Milliseconds()), 3600000*btoi(period == 0)))}
		}
		cp = runC(t, append(args, traceArg(path)...)...)
		select {
		case <-cp.done:
		case <-time.After(10 * time.Minute):
			t.Fatal("the C++ host did not end")
		}
	}
	if cp == nil {
		return
	}
	for _, l := range cp.all() {
		if l == "" || (l[0] >= '0' && l[0] <= '9') { // a time line
			continue
		}
		t.Log(l)
		if _, rest, ok := strings.Cut(l, "over100ms="); ok && !strings.HasPrefix(rest, "0") {
			t.Errorf("the C++ host had calls over 100 ms: no timer of Link may be waited for")
		}
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}
