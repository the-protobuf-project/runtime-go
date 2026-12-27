package peer

import (
	"fmt"
	"strings"
	"testing"
)

func item(n int) string { return encodeHex([]byte{byte(n), byte(n * 3)}) }

func callID(t *testing.T, s *side) string {
	for _, e := range s.events {
		if f := strings.Fields(e); f[0] == "request" {
			return f[1]
		}
	}
	t.Fatal("no request")
	return ""
}

func openCall(t *testing.T, r *rig) string {
	r.a.rc(t, 0, "call %T 1 32 60000 7 -")
	r.until(func() bool { return r.b.count("request ") == 1 })
	return callID(t, r.b)
}

func TestWindowWord(t *testing.T) {
	c, _ := parseCommand(initLine)
	d, _ := parseCommand(initLine + " 4")
	if c.init.streamWindow != 0 || d.init.streamWindow != 4 {
		t.Fatal("window word")
	}
	isErr(t, newTestPeer(t).send(initLine+" 4 5"), "two words")
	isErr(t, newTestPeer(t).send(initLine+" x"), "not a number")
}

func TestNoCallIsNotFound(t *testing.T) {
	p := newTestPeer(t)
	p.send(initLine + " 4")
	for _, line := range []string{"item 1 5 aa", "end 1 5", "ritem 1 9 aa", "consume 1 caller 5 1", "consume 1 callee 9 1"} {
		equal(t, p.send(line), ok(-10), line)
	}
	equal(t, p.send("consume 1 callee 9 0"), ok(-2), "consume 0")
}

func TestRequestStreamAndCredit(t *testing.T) {
	r := newRig(t)
	r.start(40, "4", "4")
	r.open(1)
	call := openCall(t, r)
	for n := 1; n <= 4; n++ {
		r.a.rc(t, 0, fmt.Sprintf("item %%T 7 %s", item(n)))
		r.until(func() bool { return r.b.count("item ") == n })
	}
	if !r.b.has("item "+call+" "+item(1)) || !r.b.has("item "+call+" "+item(4)) {
		t.Fatal(r.b.events)
	}
	r.a.rc(t, -1, "item %T 7 "+item(5))
	r.b.rc(t, 0, "consume %T callee "+call+" 2")
	r.until(func() bool { return r.a.count("event CAN_SEND") >= 1 })
	r.a.rc(t, 0, "item %T 7 "+item(5))
	r.a.rc(t, 0, "end %T 7")
	r.until(func() bool { return r.b.count("event REQUEST_END") == 1 })
	r.b.rc(t, 0, "reply %T "+call+" 0 beef")
	r.until(func() bool { return r.a.count("result ") == 1 })
	if !r.a.has("result 7 0 beef") || !r.b.has("event REQUEST_END "+call) {
		t.Fatal(r.transcript.String())
	}
}

func TestReplyStream(t *testing.T) {
	r := newRig(t)
	r.start(40, "4", "4")
	r.open(1)
	call := openCall(t, r)
	for n := 1; n <= 3; n++ {
		r.b.rc(t, 0, fmt.Sprintf("ritem %%T %s %s", call, item(n)))
		r.until(func() bool { return r.a.count("ritem ") == n })
	}
	for n := 1; n <= 3; n++ {
		if !r.a.has("ritem 7 " + item(n)) {
			t.Fatal(r.a.events)
		}
	}
	r.a.rc(t, 0, "consume %T caller 7 3")
	r.a.rc(t, -2, "consume %T caller 7 1")
	r.b.rc(t, 0, "reply %T "+call+" 0 -")
	r.until(func() bool { return r.a.count("result ") == 1 })
	if !r.a.has("result 7 0 -") {
		t.Fatal("result")
	}
}

func TestWindowZeroIsRefusedLocally(t *testing.T) {
	r := newRig(t)
	r.start(40, "4", "0")
	r.open(1)
	call := openCall(t, r)
	r.shuttle()
	before := r.a.send("counters")
	r.a.rc(t, -13, "item %T 7 "+item(1))
	r.a.rc(t, -13, "end %T 7")
	r.b.rc(t, -13, "ritem %T "+call+" "+item(1))
	if r.a.poll() != "" || r.b.poll() != "" {
		t.Fatal("a unit was sent")
	}
	equal(t, r.a.send("counters"), before, "counters")
}
