package peer

import (
	"strings"
	"testing"
)

func payload(n, seed int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + seed)
	}
	return encodeHex(b)
}

func TestHandshakeOpensBothSides(t *testing.T) {
	r := newRig(t)
	r.start(24)
	r.open(1)
	if !r.a.has("event OPEN 256") || !r.b.has("event OPEN 256") {
		t.Fatal(r.transcript.String())
	}
}

func TestAcknowledgedPublishBothWays(t *testing.T) {
	r := newRig(t)
	r.start(24)
	r.open(1)
	ab, ba := payload(100, 1), payload(150, 2)
	r.a.rc(t, 0, "publish %T 1 32 ack 7 "+ab)
	r.b.rc(t, 0, "publish %T 2 40 ack 8 "+ba)
	r.until(func() bool { return r.a.count("done") == 1 && r.b.count("done") == 1 })
	for _, w := range []struct {
		s *side
		e string
	}{{r.a, "done 7 0"}, {r.b, "done 8 0"}, {r.b, "message 1 32 1 " + ab}, {r.a, "message 2 40 1 " + ba}} {
		if !w.s.has(w.e) {
			t.Errorf("%s missing %.40s", w.s.name, w.e)
		}
	}
}

func TestBestEffortAndRefusedPublish(t *testing.T) {
	r := newRig(t)
	r.start(24)
	r.open(1)
	small, large := payload(5, 3), payload(90, 4)
	r.a.send("publish %T 1 33 be 0 " + small)
	r.b.send("publish %T 3 34 be 0 " + large)
	r.shuttle()
	if !r.b.has("message 1 33 0 "+small) || !r.a.has("message 3 34 0 "+large) || r.a.count("done") != 0 {
		t.Fatal(r.transcript.String())
	}
	r.a.send("publish %T 1 32 ack 1 " + payload(10, 5))
	r.a.rc(t, -1, "publish %T 1 32 ack 2 "+payload(10, 6))
	r.until(func() bool { return r.a.count("done") >= 1 })
	r.shuttle()
	if r.a.count("done") != 1 || !r.a.has("done 1 0") {
		t.Fatal("a refused publish left a tag")
	}
}

func TestPingNotOpenCountersClose(t *testing.T) {
	r := newRig(t)
	r.start(24)
	r.a.rc(t, -6, "publish %T 1 32 be 0 -")
	r.open(1)
	r.a.rc(t, 0, "ping %T 9")
	r.until(func() bool { return r.a.count("done") == 1 })
	if !r.a.has("done 9 0") {
		t.Fatal("ping")
	}
	f := strings.Fields(r.a.send("counters")[0])
	if len(f) != 11 || f[4] != "1" || f[1] == "0" || f[2] == "0" {
		t.Fatalf("counters %q", f)
	}
	r.a.rc(t, 0, "close %T")
	r.shuttle()
	if !r.b.has("event LOST 2") || r.a.count("event LOST") != 0 {
		t.Fatal(r.transcript.String())
	}
	r.a.rc(t, -6, "ping %T 3")
}

func TestRestart(t *testing.T) {
	r := newRig(t)
	r.start(24)
	r.open(1)
	r.b.send("publish %T 2 40 ack 5 0102")
	got := r.b.send("restart %T")
	equal(t, got, []string{"done 5 14", "event LOST 4", "rc 0", "ok"}, "restart")
	r.open(2)
	if !r.a.has("event LOST 3") || r.a.count("event LOST") != 1 {
		t.Fatal(r.transcript.String())
	}
	r.a.send("publish %T 1 32 ack 11 aabbcc")
	r.b.send("publish %T 1 32 ack 12 ddee")
	r.until(func() bool { return r.a.count("done 11") == 1 && r.b.count("done 12") == 1 })
	if !r.b.has("message 1 32 1 aabbcc") || !r.a.has("message 1 32 1 ddee") {
		t.Fatal("after restart")
	}
	equal(t, r.b.send("restart %T")[:1], []string{"event LOST 4"}, "second restart")
	equal(t, r.b.send("counters"), []string{"counters 0 0 0 0 0 0 0 0 0 0", "rc 0", "ok"}, "fresh counters")
}

func session(t *testing.T) string {
	r := newRig(t)
	r.start(24)
	r.open(1)
	r.a.send("publish %T 1 32 ack 1 " + payload(80, 0))
	r.b.send("publish %T 2 33 be 0 aa55")
	r.until(func() bool { return r.a.count("done") == 1 })
	r.b.send("restart %T")
	r.open(2)
	r.a.send("close %T")
	r.shuttle()
	return r.transcript.String()
}

func TestTwoRunsAreEqual(t *testing.T) {
	first := session(t)
	if len(first) < 1000 || first != session(t) {
		t.Fatal("transcripts differ")
	}
	script := "init A 40 1 4 200 2 3 4 256 17\nup 1000\npoll 1000\ndeadline\ncounters\nbogus\nquit\n"
	var x, y strings.Builder
	newLockstep(&x).serve(strings.NewReader(script))
	newLockstep(&y).serve(strings.NewReader(script))
	if x.String() != y.String() || !strings.HasPrefix(x.String(), "linkpeer 1\n") || !strings.HasSuffix(x.String(), "rc 0\nok\n") {
		t.Fatal(x.String())
	}
}
