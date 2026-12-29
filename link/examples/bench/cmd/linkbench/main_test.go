package main

import (
	"bytes"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestAShortRunOnMemoryIsValidAndWritesTheFormat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m.json")
	var code int
	var out string
	for try := 0; try < 3; try++ { // the warm check can fail on a busy machine; it is meant to
		var errw string
		code, out, errw = runArgs("--role", "both", "--transport", "memory", "--case", "echo.12", "--layer", "gen", "--layer", "raw", "--layer", "codec",
			"--calls", "300", "--runs", "3", "--warmup", "300", "--sizes", "12,8", "--pair-id", "p-test", "--out", path)
		if code == 0 {
			break
		}
		t.Logf("try %d: exit %d: %s", try, code, errw)
	}
	if code != 0 {
		t.Fatalf("exit %d", code)
	}
	want := "START\nEND\nSTART\nEND\nWROTE " + path + "\n"
	if out != want {
		t.Errorf("stdout = %q, want only START, END and WROTE lines: %q", out, want)
	}
	d := read(t, path)
	if d.Format != "tpp-link-bench/1" || len(d.Results) != 3 || d.Run.Role != "both" || d.Machine.ClockResNS <= 0 || d.Software.ReleaseCheck {
		t.Fatalf("format %q, %d results, role %q, release check %v", d.Format, len(d.Results), d.Run.Role, d.Software.ReleaseCheck)
	}
	for _, e := range d.Results {
		if !e.Valid || e.Transport == "" || e.Variant != "plain" || e.HostRuntime != "go" {
			t.Errorf("%s %s: valid %v, transport %q", e.Case, e.Layer, e.Valid, e.Transport)
		}
		if e.Layer == "codec" && (e.Transport != "none" || e.EncodeNS == nil || e.P50 != nil) {
			t.Errorf("codec entry %s: transport %q", e.Case, e.Transport)
		}
		if e.Layer != "codec" && (e.P50 == nil || e.TxBytes == nil || e.Counters.SessionsLost != 0) {
			t.Errorf("%s %s: p50 %v, tx bytes %v", e.Case, e.Layer, e.P50, e.TxBytes)
		}
	}
	validator(t, path)
}

func TestStreamsRunAtBothLayersOnMemory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.json")
	if code, _, errw := runArgs("--role", "both", "--case", "feed.8", "--case", "sink.8", "--layer", "gen", "--layer", "raw", "--runs", "2", "--warmup", "20", "--out", path); code > 1 {
		t.Fatalf("exit %d: %s", code, errw)
	}
	d := read(t, path)
	if len(d.Results) != 4 {
		t.Fatalf("%d results, want 4", len(d.Results))
	}
	for _, e := range d.Results {
		if e.CallsPerRun != 20 || e.ItemsPerS == nil || e.RequestBytes != 15 || e.ReplyBytes < 5 || e.CallsTotal != 40 {
			t.Errorf("%s %s: calls per run %d, items %v, request bytes %d, reply bytes %d", e.Case, e.Layer, e.CallsPerRun, e.ItemsPerS, e.RequestBytes, e.ReplyBytes)
		}
		if strings.HasPrefix(e.Case, "feed") && e.FirstItem == nil {
			t.Errorf("%s %s: no first item time", e.Case, e.Layer)
		}
	}
	validator(t, path)
}

func TestARunAtEightInFlightAndTheTraceVariantsAreRecorded(t *testing.T) {
	for _, v := range []string{"trace_off", "trace_empty", "trace_ring"} {
		path := filepath.Join(t.TempDir(), v+".json")
		if code, _, errw := runArgs("--role", "both", "--case", "echo.12", "--in-flight", "8", "--variant", v, "--calls", "400", "--runs", "2", "--warmup", "200", "--out", path); code > 1 {
			t.Fatalf("%s: exit %d: %s", v, code, errw)
		}
		if e := read(t, path).Results[0]; e.Variant != v || e.InFlight != 8 || e.InFlightSeen < 2 {
			t.Errorf("%s: variant %q, in flight %d, seen %d", v, e.Variant, e.InFlight, e.InFlightSeen)
		}
	}
}

// lockedBuffer is a buffer that one goroutine writes while another reads it.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

// Write appends to the buffer.
func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

// String returns what was written so far.
func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func TestAPairOverUDPWritesAHostFileAndADeviceFileThatJoin(t *testing.T) {
	dir := t.TempDir()
	hp, dp := freePort(t), freePort(t)
	hf, df := filepath.Join(dir, "h.json"), filepath.Join(dir, "d.json")
	var dout lockedBuffer
	var derr bytes.Buffer
	var wg sync.WaitGroup
	wg.Add(1)
	var dcode int
	go func() {
		defer wg.Done()
		dcode = run([]string{"--role", "device", "--transport", "udp", "--bind", fmt.Sprintf("127.0.0.1:%d", dp), "--addr", fmt.Sprintf("127.0.0.1:%d", hp),
			"--case", "echo.12", "--layer", "gen", "--pair-id", "p-udp", "--idle", "1s", "--out", df}, &dout, &derr, nil)
	}()
	for i := 0; i < 200 && !strings.Contains(dout.String(), "READY"); i++ {
		sleepMS(25)
	}
	code, _, errw := runArgs("--role", "host", "--transport", "udp", "--bind", fmt.Sprintf("127.0.0.1:%d", hp), "--addr", fmt.Sprintf("127.0.0.1:%d", dp),
		"--case", "echo.12", "--layer", "gen", "--pair-id", "p-udp", "--calls", "300", "--runs", "3", "--warmup", "300", "--out", hf)
	wg.Wait()
	if code > 1 || dcode != 0 {
		t.Fatalf("host exit %d (%s), device exit %d (%s)", code, errw, dcode, derr.String())
	}
	h, d := read(t, hf).Results[0], read(t, df).Results[0]
	if d.Role != "device" || h.Role != "host" || h.PairID != d.PairID || h.Case != d.Case || h.Layer != d.Layer || h.InFlight != d.InFlight {
		t.Errorf("the entries do not join: %s/%s %s/%s", h.Role, d.Role, h.PairID, d.PairID)
	}
	if d.Runs != 3 || d.CallsTotal != 900 || d.TxUnits == nil || d.Counters.SessionsLost != 0 || d.P50 != nil {
		t.Errorf("device: runs %d, calls %d, units known %t, lost %d", d.Runs, d.CallsTotal, d.TxUnits != nil, d.Counters.SessionsLost)
	}
	if h.TxBytes != nil {
		t.Error("the UDP driver gives no transport to count, so its bytes are null, not 0")
	}
	validator(t, hf, df)
}
