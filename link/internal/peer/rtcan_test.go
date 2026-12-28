package peer

import (
	"strings"
	"testing"
)

func TestParseCANMode(t *testing.T) {
	for _, a := range []string{"--can-udp 4000 4001", "--can-udp 1 65535 --fd"} {
		cfg, err := parseRealTime(strings.Fields(a))
		if err != nil || !cfg.can || cfg.fd != strings.HasSuffix(a, "--fd") {
			t.Errorf("%q: %+v, %v", a, cfg, err)
		}
	}
	for _, a := range []string{"--can-udp", "--can-udp 4000", "--can-udp 0 5", "--can-udp 5 6 --fd x", "--can-udp 5 6 --bad mild", "--can-udp 5 6 fd"} {
		if _, err := parseRealTime(strings.Fields(a)); err == nil {
			t.Errorf("%q parsed", a)
		}
	}
}

// The init line of a CAN peer has FLAGS 5, and the one of a UDP peer FLAGS 1.
func TestCANInitFlags(t *testing.T) {
	a, b := freePort(t), freePort(t)
	p := startCfg(t, rtConfig{local: a, remote: b, can: true})
	p.send("init A 244 1 4 1000 2 3 4 256 17")
	if got := p.next(t, "err"); got != "err init failed: FLAGS must be 5 over CAN frames" {
		t.Error(got)
	}
	p.send("init A 23 5 4 1000 2 3 4 256 17")
	if got := p.next(t, "err"); got != "err init refused with -2" {
		t.Error(got)
	}
	p.send("counters")
	if got := p.next(t, "err"); got != errNotInitialised {
		t.Error(got)
	}
	p.send("quit")
	p.next(t, "bye")
}

// Two Go peers carry a session over CAN frames, classic and FD: publish, a call with a reply of 700 bytes both ways, a
// cancel and a close, as TestTwoRealTimePeers does over UDP.
func TestTwoCANPeers(t *testing.T) {
	for _, fd := range []bool{false, true} {
		pa, pb := freePort(t), freePort(t)
		a, b := startCfg(t, rtConfig{local: pa, remote: pb, can: true, fd: fd}), startCfg(t, rtConfig{local: pb, remote: pa, can: true, fd: fd})
		a.send("init A 244 5 4 1000 2 3 4 256 17")
		b.send("init B 244 5 4 1000 2 3 4 256 17")
		big := strings.Repeat("ab", 700)
		a.send("publish 0 1 32 ack 7 0a0b")
		a.send("publish 0 1 33 be 8 -")
		a.send("call 0 2 40 5000 9 " + big)
		a.send("ping 0 10")
		for _, want := range []string{"done 7 0", "sent 8", "done 10 0"} {
			a.next(t, want)
		}
		b.next(t, "message 1 32 1 0a0b")
		req := strings.Fields(b.next(t, "request "))
		b.send("reply 0 " + req[1] + " 0 " + big)
		if got := a.next(t, "result 9 "); got != "result 9 0 "+big {
			t.Fatalf("fd %t: %.60s", fd, got)
		}
		a.send("call 0 2 40 60000 12 -")
		b.next(t, "request ")
		a.send("cancel 0 12")
		a.next(t, "result 12 1 -")
		b.next(t, "event CALL_CANCELLED")
		a.send("quit")
		b.send("quit")
		a.next(t, "bye")
		b.next(t, "bye")
	}
}
