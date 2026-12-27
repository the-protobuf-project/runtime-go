package peer

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

// testPeer is one lockstep peer in memory: send a line, get the lines of its answer.
type testPeer struct {
	buf bytes.Buffer
	l   *lockstep
}

func newTestPeer(t *testing.T) *testPeer {
	t.Helper()
	p := &testPeer{}
	p.l = newLockstep(&p.buf)
	p.l.ans.banner()
	if got := p.take(); len(got) != 1 || got[0] != "linkpeer 1" {
		t.Fatalf("banner %q", got)
	}
	return p
}

func (p *testPeer) take() []string {
	text := strings.TrimSuffix(p.buf.String(), "\n")
	p.buf.Reset()
	return strings.Split(text, "\n")
}

func (p *testPeer) send(line string) []string {
	p.l.handle(line)
	return p.take()
}

func ok(rc int) []string { return []string{fmt.Sprintf("rc %d", rc), "ok"} }

func equal(t *testing.T, got, want []string, what string) {
	t.Helper()
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("%s: got %q, want %q", what, got, want)
	}
}

func isErr(t *testing.T, got []string, what string) {
	t.Helper()
	if len(got) != 1 || !strings.HasPrefix(got[0], "err ") {
		t.Errorf("%s: got %q, want one err line", what, got)
	}
}

// side is one peer of a rig with its name, the shared clock and the event lines it produced.
type side struct {
	name   string
	rig    *rig
	peer   *testPeer
	events []string
}

var eventWords = []string{"message ", "request ", "done ", "result ", "event ", "item ", "ritem "}

func (s *side) send(cmd string) []string {
	line := strings.ReplaceAll(cmd, "%T", fmt.Sprint(s.rig.now))
	ans := s.peer.send(line)
	fmt.Fprintf(&s.rig.transcript, "%d %s > %s\n", s.rig.now, s.name, line)
	for _, a := range ans {
		fmt.Fprintf(&s.rig.transcript, "%d %s < %s\n", s.rig.now, s.name, a)
		for _, w := range eventWords {
			if strings.HasPrefix(a, w) {
				s.events = append(s.events, a)
			}
		}
	}
	return ans
}

func (s *side) count(prefix string) (n int) {
	for _, e := range s.events {
		if strings.HasPrefix(e, prefix) {
			n++
		}
	}
	return n
}

func (s *side) has(event string) bool {
	for _, e := range s.events {
		if e == event {
			return true
		}
	}
	return false
}

func (s *side) rc(t *testing.T, code int, line string) {
	t.Helper()
	equal(t, s.send(line), ok(code), line)
}

func (s *side) poll() string {
	for _, l := range s.send("poll %T") {
		if u, found := strings.CutPrefix(l, "unit "); found {
			return u
		}
	}
	return ""
}

func (s *side) deadline() (uint64, bool) {
	var d uint64
	for _, l := range s.send("deadline") {
		if _, err := fmt.Sscanf(l, "deadline %d", &d); err == nil {
			return d, true
		}
	}
	return 0, false
}

// rig is two peers wired back to back: what one polls, the other gets with rx.
type rig struct {
	t          *testing.T
	now        uint64
	transcript strings.Builder
	a, b       *side
}

func newRig(t *testing.T) *rig {
	r := &rig{t: t, now: 1000}
	r.a = &side{name: "A", rig: r, peer: newTestPeer(t)}
	r.b = &side{name: "B", rig: r, peer: newTestPeer(t)}
	return r
}

// start builds both links and sends up; window is the optional stream word of each side.
func (r *rig) start(unit int, window ...string) {
	w := [2]string{}
	for i := range window {
		w[i] = " " + window[i]
	}
	r.a.send(fmt.Sprintf("init A %d 1 4 200 2 3 4 256 17%s", unit, w[0]))
	r.b.send(fmt.Sprintf("init B %d 1 4 200 2 3 4 256 17%s", unit, w[1]))
	r.a.send("up %T")
	r.b.send("up %T")
}

func (r *rig) drain(from, to *side) (n int) {
	for u := from.poll(); u != ""; u = from.poll() {
		to.send("rx %T " + u)
		n++
	}
	return n
}

// shuttle moves every unit of both sides to the other until none is left.
func (r *rig) shuttle() {
	for r.drain(r.a, r.b)+r.drain(r.b, r.a) > 0 {
	}
}

// until steps (jump to the earliest deadline, tick both) until done holds.
func (r *rig) until(done func() bool) {
	r.t.Helper()
	r.shuttle()
	for i := 0; !done(); i++ {
		da, oka := r.a.deadline()
		db, okb := r.b.deadline()
		if i > 500 || (!oka && !okb) {
			r.t.Fatalf("not reached after %d steps\n%s", i, r.transcript.String())
		}
		next := min(da, db)
		if !oka {
			next = db
		} else if !okb {
			next = da
		}
		r.now = max(r.now, next)
		r.a.send("tick %T")
		r.b.send("tick %T")
		r.shuttle()
	}
}

func (r *rig) open(times int) {
	r.t.Helper()
	r.until(func() bool { return r.a.count("event OPEN") >= times && r.b.count("event OPEN") >= times })
}
