package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

// TestUsage: a wrong command line is exit code 2 and a usage line, and nothing on out.
func TestUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"-mqtt"}, {"-mqtt", "tcp://127.0.0.1:1"}, {"-mqtt", "tcp://127.0.0.1:1", "-device", "a b"},
		{"-mqtt", "tcp://127.0.0.1:1", "-device", "d", "-prefix", "/x"}, {"-mqtt", "tcp://127.0.0.1:1", "-device", "d", "-seconds", "-1"},
		{"-mqtt", "tcp://127.0.0.1:1", "-device", "d", "extra"}} {
		var out, errw bytes.Buffer
		if rc := run(context.Background(), args, &out, &errw); rc != exitUsage || out.Len() != 0 || errw.Len() == 0 {
			t.Errorf("%v: exit %d, out %q, usage %q", args, rc, out.String(), errw.String())
		}
	}
}

// TestStopsAfterTheSeconds: with no broker the device never says "listening", and
// it stops by itself after its seconds, with the first lines and the last.
func TestStopsAfterTheSeconds(t *testing.T) {
	var out, errw bytes.Buffer
	if rc := run(context.Background(), []string{"-mqtt", "tcp://127.0.0.1:1", "-device", "d", "-seconds", "1"}, &out, &errw); rc != 0 {
		t.Fatalf("exit %d: %s %s", rc, out.String(), errw.String())
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) < 3 || !strings.HasPrefix(lines[0], "device: starter_device (Go, runtime-go), MQTT tcp://127.0.0.1:1, prefix tpp/link, device d") ||
		!strings.HasPrefix(lines[1], "device: table: ") || lines[len(lines)-1] != "device: stopped" || strings.Contains(out.String(), "listening") {
		t.Fatalf("lines:\n%s", out.String())
	}
}
