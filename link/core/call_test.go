package core

import (
	"bytes"
	"errors"
	"testing"
)

// echo makes b answer every request with the payload it got.
func echo(p *pair) {
	p.rb.onReq = func(q Request) error {
		return p.b.Reply(q.CallID, 0, q.Payload, p.now)
	}
}

func TestCallAndReply(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	echo(p)
	id, err := p.a.Call(1, 32, 1000, []byte("ping"), p.now)
	p.must(err)
	p.pump()
	if len(p.ra.results) != 1 || p.ra.results[0].CallID != id || string(p.ra.results[0].Payload) != "ping" {
		t.Fatalf("a: %v", p.ra.log)
	}
	if p.rb.requests[0].DeadlineMs < 1 || p.rb.requests[0].DeadlineMs > 1000 {
		t.Fatalf("deadline field %d", p.rb.requests[0].DeadlineMs)
	}
	// every entry is free again: four more calls go through
	for i := 0; i < 8; i++ {
		_, err := p.a.Call(1, 32, 1000, nil, p.now)
		p.must(err)
		p.pump()
	}
}

func TestCallDeadlineAndLateReply(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	id, err := p.a.Call(1, 32, 50, []byte{1}, p.now)
	p.must(err)
	p.pump() // b's handler keeps the call
	p.advance(50)
	if len(p.ra.results) != 1 || p.ra.results[0].Status != StatusDeadlineExceeded || p.ra.results[0].CallID != id {
		t.Fatalf("a: %v", p.ra.log)
	}
	if !p.rb.has(EventCallCancelled) && !p.rb.has(EventCallExpired) {
		t.Fatalf("b: %v", p.rb.log)
	}
	if err := p.b.Reply(id, 0, nil, p.now); !errors.Is(err, ErrNotFound) {
		t.Fatalf("late reply: %v", err)
	}
	if p.a.Counter(CallsExpired) != 1 {
		t.Fatal("expired counter")
	}
}

func TestCancel(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	id, err := p.a.Call(1, 32, 5000, []byte{1}, p.now)
	p.must(err)
	p.pump()
	if err := p.a.Cancel(99, p.now); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown: %v", err)
	}
	p.must(p.a.Cancel(id, p.now))
	if len(p.ra.results) != 1 || p.ra.results[0].Status != StatusCancelled {
		t.Fatalf("a: %v", p.ra.log)
	}
	p.must(p.a.Cancel(id, p.now)) // already cancelled: OK, no effect
	p.pump()
	if !p.rb.has(EventCallCancelled) {
		t.Fatalf("b: %v", p.rb.log)
	}
}

func TestCallRefusals(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	p.rb.onReq = func(Request) error { return ErrNoHandler }
	id, err := p.a.Call(1, 32, 5000, nil, p.now)
	p.must(err)
	p.pump()
	if len(p.ra.results) != 1 || p.ra.results[0].Status != StatusUnimplemented || p.ra.results[0].CallID != id {
		t.Fatalf("a: %v", p.ra.log)
	}
	for _, c := range []struct {
		ch, id, dl int
		want       error
	}{{0, 32, 10, ErrInvalidArgument}, {1, 32, 0, ErrInvalidArgument}, {1, 32, 2097152, ErrInvalidArgument},
		{1, 40, 10, ErrUnknownID}} {
		if _, err := p.a.Call(c.ch, c.id, c.dl, nil, p.now); !errors.Is(err, c.want) {
			t.Errorf("call %+v: %v", c, err)
		}
	}
}

func TestSessionLostFailsCalls(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	id, _ := p.a.Call(1, 32, 5000, nil, p.now)
	p.pump()
	p.must(p.a.TransportDown(p.now))
	if len(p.ra.results) != 1 || p.ra.results[0].Status != StatusUnavailable || p.ra.results[0].CallID != id {
		t.Fatalf("a: %v", p.ra.log)
	}
	if _, err := p.a.Call(1, 32, 100, nil, p.now); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("after loss: %v", err)
	}
}

func TestReplyInsideHandlerAndStatus(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	p.rb.onReq = func(q Request) error {
		return p.b.Reply(q.CallID, int(StatusNotFound), []byte("no"), p.now)
	}
	_, err := p.a.Call(1, 32, 1000, nil, p.now)
	p.must(err)
	p.pump()
	if len(p.ra.results) != 1 || p.ra.results[0].Status != StatusNotFound || !bytes.Equal(p.ra.results[0].Payload, []byte("no")) {
		t.Fatalf("a: %v", p.ra.log)
	}
	if err := p.b.Reply(1, 17, nil, p.now); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("status 17: %v", err)
	}
}

func TestHandlerPanicIsContained(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	p.rb.onMsg = func(Message) error { panic("boom") }
	p.must(p.a.Publish(1, 32, true, []byte{1}, p.now))
	buf := make([]byte, 300)
	n, err := p.a.PollSend(buf, p.now)
	p.must(err)
	func() {
		defer func() {
			if r := recover(); r != "boom" {
				t.Fatalf("recover: %v", r)
			}
		}()
		_ = p.b.Receive(buf[:n], p.now)
	}()
	// the core is whole: the packet was answered MALFORMED
	p.rb.onMsg = nil
	p.pump()
	if len(p.ra.results) != 1 || p.ra.results[0].Status != StatusInvalidArgument {
		t.Fatalf("a: %v", p.ra.log)
	}
}

func TestEntryPointInsideCallback(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	var inner error
	p.rb.onMsg = func(Message) error {
		inner = p.b.TransportDown(p.now)
		return nil
	}
	p.must(p.a.Publish(1, 32, false, []byte{1}, p.now))
	p.pump()
	if !errors.Is(inner, ErrBadState) {
		t.Fatalf("inner: %v", inner)
	}
}
