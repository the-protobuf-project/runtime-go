package core

import (
	"fmt"
	"strings"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/trace"
)

const (
	chCall   = 2  // the channel of the calls of the scenarios
	chPub    = 1  // the channel of the publishes
	methodID = 33 // an id of the table of defaultConfig
)

var body = []byte{8, 1}

// line writes the fields of an event that a scenario compares, in the order
// of the lines of the Kotlin tests: the code, side, channel, kind, call id,
// seq, status, size and aux.
func line(e trace.Event) string {
	return fmt.Sprintf("%s s%d ch%d k%d c%d q%d st%d sz%d aux%d", e.Code, e.Side, e.Channel, e.Kind, e.CallID,
		e.Seq, e.Status, e.Size, e.Aux)
}

// lines are the events of a log as lines.
func (l *tlog) lines() []string {
	var out []string
	for _, e := range l.events {
		out = append(out, line(e))
	}
	return out
}

// same fails the test when two lists differ, and shows both.
func same(t *testing.T, what string, got, want []string) {
	t.Helper()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("%s:\n got:\n  %s\nwant:\n  %s", what, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

// scenario is a pair of traced cores with a handler at B that does what onReq says.
func scenario(t *testing.T, mask trace.Mask, cfg Config) (*pair, *tlog, *tlog) {
	t.Helper()
	cfg.TraceMask = mask
	p := newPair(t, cfg, defaultFacts())
	ta, tb := &tlog{}, &tlog{}
	ca, cb := cfg, cfg
	ca.Trace, cb.Trace = ta, tb
	var err error
	if p.a, err = New(ca, defaultFacts(), func() uint32 { return 0x1111 }, p.ra); err != nil {
		t.Fatal(err)
	}
	if p.b, err = New(cb, defaultFacts(), func() uint32 { return 0x2222 }, p.rb); err != nil {
		t.Fatal(err)
	}
	p.open()
	ta.events, tb.events = nil, nil // the session events are not part of the scenarios
	return p, ta, tb
}

// replyLater: the handler of B returns at once and the reply is made after.
func TestUnaryCallReplyLater(t *testing.T) {
	p, ta, tb := scenario(t, trace.DefaultMask, defaultConfig())
	id, err := p.a.Call(chCall, methodID, 1000, body, p.now)
	p.must(err)
	p.pump()
	p.must(p.b.Reply(id, 0, body, p.now))
	p.pump()
	same(t, "A", ta.lines(), []string{
		"START s0 ch2 k1 c1 q0 st0 sz2 aux1000",
		"FIRST_OUT s0 ch2 k1 c1 q0 st0 sz7 aux0",
		"ACKED s0 ch2 k1 c1 q0 st0 sz0 aux0",
		"IN s0 ch2 k2 c1 q0 st0 sz2 aux0",
		"DONE s0 ch2 k1 c1 q0 st0 sz0 aux0",
	})
	same(t, "B", tb.lines(), []string{
		"IN s1 ch2 k1 c1 q0 st0 sz2 aux0",
		"HANDLER_BEGIN s1 ch2 k1 c1 q0 st0 sz0 aux0",
		"HANDLER_END s1 ch2 k1 c1 q0 st0 sz0 aux0",
		"REPLY_QUEUED s1 ch2 k2 c1 q0 st0 sz2 aux0",
		"FIRST_OUT s1 ch2 k2 c1 q0 st0 sz5 aux0",
		"ACKED s1 ch2 k2 c1 q0 st0 sz0 aux0",
		"DONE s1 ch2 k1 c1 q0 st0 sz0 aux0",
	})
	// the same call has one key at both ends: the caller's nonce and the call id
	a0, b0 := ta.events[0], tb.events[0]
	if a0.MyNonce != b0.PeerNonce || a0.PeerNonce != b0.MyNonce || a0.CallID != b0.CallID || a0.ID != methodID || b0.ID != methodID {
		t.Errorf("keys differ: %+v and %+v", a0, b0)
	}
}

// A reply() inside the handler comes before HANDLER_END (spec.md 7.3).
func TestReplyInsideTheHandler(t *testing.T) {
	p, _, tb := scenario(t, trace.DefaultMask, defaultConfig())
	p.rb.onReq = func(r Request) error { return p.b.Reply(r.CallID, 0, body, p.now) }
	_, err := p.a.Call(chCall, methodID, 1000, body, p.now)
	p.must(err)
	p.pump()
	same(t, "B", tb.codes(), []string{"IN", "HANDLER_BEGIN", "REPLY_QUEUED", "HANDLER_END", "FIRST_OUT", "ACKED", "DONE"})
}

func TestAcknowledgedPublish(t *testing.T) {
	p, ta, tb := scenario(t, trace.DefaultMask, defaultConfig())
	p.must(p.a.Publish(chPub, methodID, true, body, p.now))
	p.pump()
	same(t, "A", ta.lines(), []string{
		"START s0 ch1 k0 c0 q0 st0 sz2 aux0",
		"FIRST_OUT s0 ch1 k0 c0 q0 st0 sz3 aux0",
		"ACKED s0 ch1 k0 c0 q0 st0 sz0 aux0",
		"DONE s0 ch1 k0 c0 q0 st0 sz0 aux0",
	})
	same(t, "B", tb.lines(), []string{
		"IN s1 ch1 k0 c0 q0 st0 sz2 aux0",
		"HANDLER_BEGIN s1 ch1 k0 c0 q0 st0 sz0 aux0",
		"HANDLER_END s1 ch1 k0 c0 q0 st0 sz0 aux0",
	})
	if ta.events[0].ID != methodID || tb.events[0].ID != methodID || ta.events[0].AckReq != 1 {
		t.Errorf("the topic id and the space are in the events: %+v %+v", ta.events[0], tb.events[0])
	}
}

// A best-effort publish has no completion: DONE means that the last packet was taken.
func TestBestEffortPublish(t *testing.T) {
	p, ta, tb := scenario(t, trace.DefaultMask, defaultConfig())
	p.must(p.a.Publish(chPub, methodID, false, body, p.now))
	p.pump()
	same(t, "A", ta.codes(), []string{"START", "FIRST_OUT", "DONE"})
	same(t, "B", tb.codes(), []string{"IN", "HANDLER_BEGIN", "HANDLER_END"})
	if ta.events[0].AckReq != 0 || ta.events[2].Status != 0 {
		t.Errorf("best effort: %+v", ta.events)
	}
}

// Cancelled by the caller: DONE(CANCELLED) comes first, then the CANCEL goes out and is acknowledged.
func TestCancelledByTheCaller(t *testing.T) {
	p, ta, tb := scenario(t, trace.DefaultMask, defaultConfig())
	id, err := p.a.Call(chCall, methodID, 5000, body, p.now)
	p.must(err)
	p.pump()
	p.must(p.a.Cancel(id, p.now))
	p.pump()
	same(t, "A", ta.lines(), []string{
		"START s0 ch2 k1 c1 q0 st0 sz2 aux5000",
		"FIRST_OUT s0 ch2 k1 c1 q0 st0 sz7 aux0",
		"ACKED s0 ch2 k1 c1 q0 st0 sz0 aux0",
		"DONE s0 ch2 k1 c1 q0 st1 sz0 aux0",
		"FIRST_OUT s0 ch2 k3 c1 q1 st0 sz2 aux0",
		"ACKED s0 ch2 k3 c1 q1 st0 sz0 aux0",
	})
	same(t, "B", tb.lines(), []string{
		"IN s1 ch2 k1 c1 q0 st0 sz2 aux0",
		"HANDLER_BEGIN s1 ch2 k1 c1 q0 st0 sz0 aux0",
		"HANDLER_END s1 ch2 k1 c1 q0 st0 sz0 aux0",
		"IN s1 ch2 k3 c1 q1 st0 sz0 aux0",
		"DONE s1 ch2 k1 c1 q0 st1 sz0 aux0",
	})
}

// A deadline ends the call at both ends, each when its own timer runs.
func TestDeadline(t *testing.T) {
	p, ta, tb := scenario(t, trace.DefaultMask, defaultConfig())
	_, err := p.a.Call(chCall, methodID, 100, body, p.now)
	p.must(err)
	p.pump()
	p.advance(150)
	for name, l := range map[string]*tlog{"A": ta, "B": tb} {
		n := 0
		for _, e := range l.events {
			if e.Code == trace.Done {
				n++
				if e.Status != uint8(StatusDeadlineExceeded) {
					t.Errorf("%s: DONE status %d", name, e.Status)
				}
			}
		}
		if n != 1 {
			t.Errorf("%s: %d DONE events", name, n)
		}
	}
}
