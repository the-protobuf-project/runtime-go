package core

import (
	"fmt"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// tlog collects the events of a core.
type tlog struct{ events []trace.Event }

func (l *tlog) Trace(e trace.Event) { l.events = append(l.events, e) }

// codes lists the codes of the events, for a comparison.
func (l *tlog) codes() []string {
	var out []string
	for _, e := range l.events {
		out = append(out, e.Code.String())
	}
	return out
}

// tracedPair is a pair of cores with a hook on each, on a fake clock.
func tracedPair(t *testing.T, mask trace.Mask) (*pair, *tlog, *tlog) {
	t.Helper()
	cfg := defaultConfig()
	cfg.TraceMask = mask
	ta, tb := &tlog{}, &tlog{}
	p := newPair(t, cfg, defaultFacts())
	ca, cb := cfg, cfg
	ca.Trace, cb.Trace = ta, tb
	var err error
	if p.a, err = New(ca, defaultFacts(), func() uint32 { return 0x1111 }, p.ra); err != nil {
		t.Fatal(err)
	}
	if p.b, err = New(cb, defaultFacts(), func() uint32 { return 0x2222 }, p.rb); err != nil {
		t.Fatal(err)
	}
	return p, ta, tb
}

func TestSessionEventsAndNumbering(t *testing.T) {
	p, ta, _ := tracedPair(t, trace.Session)
	p.open()
	if got := fmt.Sprint(ta.codes()); got != "[SESSION_OPEN]" {
		t.Fatalf("events %s", got)
	}
	e := ta.events[0]
	if e.N != 1 || e.MyNonce != 0x1111 || e.PeerNonce != 0x2222 || e.Aux != 3 {
		t.Fatalf("event %+v", e)
	}
	p.must(p.a.TransportDown(p.now))
	if len(ta.events) != 2 || ta.events[1].Code != trace.SessionLost || ta.events[1].N != 2 ||
		ta.events[1].Aux != uint32(LostTransportDown) || ta.events[1].MyNonce != 0x1111 || ta.events[1].PeerNonce != 0x2222 {
		t.Fatalf("lost: %+v", ta.events)
	}
}

func TestOffAndMask(t *testing.T) {
	for name, mask := range map[string]trace.Mask{"mask 0": 0, "no session group": trace.Calls | trace.Items} {
		p, ta, tb := tracedPair(t, mask)
		p.open()
		p.must(p.a.TransportDown(p.now))
		if len(ta.events)+len(tb.events) != 0 {
			t.Errorf("%s: %d events", name, len(ta.events)+len(tb.events))
		}
	}
	p := newPair(t, defaultConfig(), defaultFacts()) // no hook at all
	p.open()
}

// reentrant calls the core from its hook.
type reentrant struct {
	c    *Core
	errs []error
}

func (r *reentrant) Trace(trace.Event) {
	r.errs = append(r.errs, r.c.Tick(0), r.c.TransportDown(0), r.c.Publish(1, 32, false, nil, 0),
		r.c.Ping(0), r.c.Cancel(1, 0), r.c.Close(0, 0), r.c.Reply(1, 0, nil, 0))
}

func TestHookCannotCallTheCore(t *testing.T) {
	cfg := defaultConfig()
	cfg.TraceMask = trace.Session
	r := &reentrant{}
	cfg.Trace = r
	p := newPair(t, defaultConfig(), defaultFacts())
	var err error
	if p.a, err = New(cfg, defaultFacts(), func() uint32 { return 1 }, p.ra); err != nil {
		t.Fatal(err)
	}
	r.c = p.a
	p.open()
	if len(r.errs) != 7 {
		t.Fatalf("the hook ran %d calls, want 7", len(r.errs))
	}
	for i, err := range r.errs {
		if err != ErrBadState {
			t.Errorf("call %d from the hook: %v, want ErrBadState", i, err)
		}
	}
	if p.a.State() != StateOpen {
		t.Fatalf("the core is damaged: %v", p.a.State())
	}
}

// panicky panics on its first event only.
type panicky struct{ seen int }

func (p *panicky) Trace(trace.Event) {
	p.seen++
	if p.seen == 1 {
		panic("hook")
	}
}

func TestHookPanicIsContained(t *testing.T) {
	cfg := defaultConfig()
	cfg.TraceMask = trace.Session
	h := &panicky{}
	cfg.Trace = h
	p := newPair(t, defaultConfig(), defaultFacts())
	var err error
	if p.a, err = New(cfg, defaultFacts(), func() uint32 { return 1 }, p.ra); err != nil {
		t.Fatal(err)
	}
	var raised any
	func() {
		defer func() { raised = recover() }()
		p.open()
	}()
	if raised != "hook" {
		t.Fatalf("the panic was not raised again at the end of the entry point: %v", raised)
	}
	if p.a.State() != StateOpen || !p.ra.has(EventOpen) {
		t.Fatalf("the core was not left whole: %v, events %v", p.a.State(), p.ra.log)
	}
	p.must(p.a.TransportDown(p.now)) // the next event still comes
	if h.seen != 2 {
		t.Fatalf("the hook saw %d events, want 2", h.seen)
	}
}
