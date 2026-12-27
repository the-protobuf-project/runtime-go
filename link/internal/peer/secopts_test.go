package peer

import (
	"context"
	"strings"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

const testKey = "000102030405060708090a0b0c0d0e0f101112131415161718191A1B1C1D1E1F"

// protect makes the link that a side builds protected, as the command line does.
func protect(t *testing.T, s *side, args ...string) {
	t.Helper()
	o, err := parseLockstep(args)
	if err != nil {
		t.Fatal(err)
	}
	if s.peer.l.exec.h.sec, err = o.security(); err != nil {
		t.Fatal(err)
	}
}

func TestCommandLineOfAProtectedPeer(t *testing.T) {
	bad := [][]string{
		{"--key"}, {"--key", "00"}, {"--key", testKey + "0"}, {"--key", strings.Repeat("zz", 32)},
		{"--key", "-" + testKey[1:]}, {"--key", testKey, "--key-id"}, {"--key", testKey, "--key-id", "256"},
		{"--key", testKey, "--key-id", "-1"}, {"--key", testKey, "--key-id", "+1"}, {"--key", testKey, "--key-id", "x"},
		{"--key", testKey, "--key-id", ""}, {"--wrong-key"}, {"--key-id", "3", "--wrong-key"}, {"--bogus"}, {"extra"},
		{"--key", testKey, "--udp", "5000", "5001"}, {"--udp", "5000", "5001", "--key", testKey},
		{"--udp", "5000", "5001", "--key-id", "1"}, {"--udp", "5000", "5001", "--wrong-key"},
	}
	for _, args := range bad {
		var out strings.Builder
		if code := Run(context.Background(), args, strings.NewReader("quit\n"), &out); code != 2 || out.Len() != 0 {
			t.Errorf("%q: exit %d, stdout %q; want 2 and nothing", args, code, out.String())
		}
	}
	good := [][]string{
		nil, {"--key", testKey}, {"--key", strings.ToLower(testKey), "--key-id", "255"}, {"--key-id", "7"},
		{"--wrong-key", "--key", testKey}, {"--key", "x", "--key", testKey}, {"--key-id", "0", "--key", testKey, "--key-id", "9"},
	}
	for _, args := range good {
		var out strings.Builder
		if code := Run(context.Background(), args, strings.NewReader("quit\n"), &out); code != 0 || !strings.HasPrefix(out.String(), "linkpeer 1\n") {
			t.Errorf("%q: exit %d, stdout %q", args, code, out.String())
		}
	}
}

func TestWrongKeyFlipsBitZero(t *testing.T) {
	o, _ := parseLockstep([]string{"--wrong-key", "--key", "00" + testKey[2:]})
	p, _ := parseLockstep([]string{"--key", "00" + testKey[2:]})
	if o.key[0] != 0x01 || p.key[0] != 0 || o.key[1] != p.key[1] {
		t.Fatalf("%x %x", o.key[0], p.key[0])
	}
}

func TestTwoProtectedPeersOpenAndSurviveARestart(t *testing.T) {
	r := newRig(t)
	for _, s := range []*side{r.a, r.b} {
		protect(t, s, "--key", testKey, "--key-id", "7")
	}
	r.start(64)
	r.open(1)
	for _, s := range []*side{r.a, r.b} {
		if s.count("event SECURITY_") != 0 {
			t.Fatal(r.transcript.String())
		}
	}
	ab, ba := payload(100, 1), payload(150, 2)
	r.a.rc(t, 0, "publish %T 1 32 ack 7 "+ab)
	r.b.rc(t, 0, "publish %T 2 40 ack 8 "+ba)
	r.until(func() bool { return r.a.count("done") == 1 && r.b.count("done") == 1 })
	if !r.b.has("message 1 32 1 "+ab) || !r.a.has("message 2 40 1 "+ba) {
		t.Fatal(r.transcript.String())
	}
	r.b.send("restart %T")
	r.open(2)
}

func runTo(r *rig, ms uint64) {
	for end := r.now + ms; r.now < end; {
		r.shuttle()
		r.now += 500
		r.a.send("tick %T")
		r.b.send("tick %T")
	}
	r.shuttle()
}

func TestWrongKeyNeverOpens(t *testing.T) {
	r := newRig(t)
	protect(t, r.a, "--key", testKey, "--key-id", "7")
	protect(t, r.b, "--key", testKey, "--key-id", "7", "--wrong-key")
	r.start(64)
	runTo(r, 30000)
	seen := 0
	for _, s := range []*side{r.a, r.b} {
		if s.count("event OPEN") != 0 || s.count("message") != 0 || s.count("request") != 0 {
			t.Fatal(r.transcript.String())
		}
		seen += s.count("event SECURITY_REFUSED 8")
		if s.count("event SECURITY_REFUSED") != s.count("event SECURITY_REFUSED 8") {
			t.Fatalf("%s: another status\n%s", s.name, r.transcript.String())
		}
		if f := strings.Fields(s.send("counters")[0]); f[4] != "0" {
			t.Fatalf("%s: sessions opened %s", s.name, f[4])
		}
	}
	if seen == 0 {
		t.Fatal("no SECURITY_REFUSED 8")
	}
}

func TestOneSideOff(t *testing.T) {
	for _, protectedSide := range []string{"A", "B"} {
		r := newRig(t)
		on, off := r.a, r.b
		if protectedSide == "B" {
			on, off = r.b, r.a
		}
		protect(t, on, "--key", testKey, "--key-id", "7")
		r.start(64)
		runTo(r, 30000)
		if on.count("event OPEN")+off.count("event OPEN") != 0 || on.count("event SECURITY_DIFFERS 0") == 0 {
			t.Fatalf("%s protected: %s", protectedSide, r.transcript.String())
		}
		if off.count("event SECURITY_") != 0 || on.count("event SECURITY_REFUSED") != on.count("event SECURITY_REFUSED 4") {
			t.Fatalf("%s protected: %s", protectedSide, r.transcript.String())
		}
	}
}

func TestAFailedProtectedInitLeavesNoLink(t *testing.T) {
	r := newRig(t)
	r.start(64)
	r.a.peer.l.exec.h.sec = &core.Security{} // a provider that is missing
	r.a.rc(t, -2, "init A 64 1 4 200 2 3 4 256 17")
	isErr(t, r.a.send("up %T"), "up after a failed protected init")
	protect(t, r.a, "--key", testKey)
	r.a.rc(t, 0, "init A 64 1 4 200 2 3 4 256 17")
	r.a.rc(t, 0, "up %T")
}
