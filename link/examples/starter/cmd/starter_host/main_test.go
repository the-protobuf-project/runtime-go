package main

import (
	"bytes"
	"context"
	"net"
	"slices"
	"testing"
)

// TestUsage: a wrong command line is exit code 2 and a usage line, and nothing on out.
func TestUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"4000"}, {"0", "4001"}, {"4000", "x"}, {"4000", "4001", "h", "extra"}, {"70000", "4001"},
		{"-mqtt"}, {"-mqtt", "tcp://127.0.0.1:1"}, {"-mqtt", "tcp://127.0.0.1:1", "-device", "bad id"},
		{"-mqtt", "tcp://127.0.0.1:1", "-device", "d", "-prefix", "a//b"}, {"-mqtt", "tcp://127.0.0.1:1", "-device", "d", "extra"}} {
		var out, errw bytes.Buffer
		if rc := run(args, &out, &errw); rc != exitUsage || out.Len() != 0 || errw.Len() == 0 {
			t.Errorf("%v: exit %d, out %q, usage %q", args, rc, out.String(), errw.String())
		}
	}
}

// TestPortTaken: a local port that another socket holds is exit code 4.
func TestPortTaken(t *testing.T) {
	var lc net.ListenConfig
	c, err := lc.ListenPacket(context.Background(), "udp", "127.0.0.1:0")
	if err != nil {
		t.Skip("no loopback:", err)
	}
	defer func() { _ = c.Close() }()
	_, p, _ := net.SplitHostPort(c.LocalAddr().String())
	var out, errw bytes.Buffer
	if rc := run([]string{p, "9"}, &out, &errw); rc != exitPort {
		t.Errorf("port %s taken: exit %d, out %q", p, rc, out.String())
	}
}

// TestSplitCase: -case NAME may stand anywhere, and the rest of the command line is what it was.
func TestSplitCase(t *testing.T) {
	for _, c := range []struct {
		in   []string
		rest []string
		name string
		ok   bool
	}{
		{[]string{"4000", "4001"}, []string{"4000", "4001"}, "", true},
		{[]string{"-case", "bounds", "4000", "4001"}, []string{"4000", "4001"}, "bounds", true},
		{[]string{"-mqtt", "u", "-case=bounds", "-device", "d"}, []string{"-mqtt", "u", "-device", "d"}, "bounds", true},
		{[]string{"4000", "4001", "-case", "phases"}, []string{"4000", "4001"}, "phases", true},
		{[]string{"-case"}, nil, "", false},
		{[]string{"-case", "other", "4000", "4001"}, []string{"4000", "4001"}, "other", false},
	} {
		rest, name, ok := splitCase(c.in)
		if !slices.Equal(rest, c.rest) || name != c.name || ok != c.ok {
			t.Errorf("%v: %v %q %t, want %v %q %t", c.in, rest, name, ok, c.rest, c.name, c.ok)
		}
	}
	var out, errw bytes.Buffer
	if rc := run([]string{"-case", "other", "4000", "4001"}, &out, &errw); rc != exitUsage || out.Len() != 0 {
		t.Errorf("an unknown case: exit %d, out %q", rc, out.String())
	}
}
