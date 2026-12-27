package core

import (
	"errors"
	"testing"
)

// streamCall opens a call from a to b on channel 1 and returns its id.
func streamCall(p *pair) int {
	id, err := p.a.Call(1, 32, 60000, nil, p.now)
	p.must(err)
	p.pump()
	return id
}

func TestRequestStreamCredit(t *testing.T) {
	cfg := defaultConfig()
	cfg.StreamWindow = 2
	p := newPair(t, cfg, defaultFacts())
	p.open()
	id := streamCall(p)
	p.must(p.a.Item(id, []byte{1}, p.now))
	p.pump()
	p.must(p.a.Item(id, []byte{2}, p.now))
	p.pump()
	if err := p.a.Item(id, []byte{3}, p.now); !errors.Is(err, ErrWouldBlock) {
		t.Fatalf("no credit: %v", err)
	}
	if len(p.rb.items) != 2 {
		t.Fatalf("items %d", len(p.rb.items))
	}
	p.must(p.b.Consume(Callee, id, 1, p.now)) // threshold ceil(2/2) = 1: a GRANT is pending
	p.pump()
	if !p.ra.has(EventCanSend) {
		t.Fatalf("no CAN_SEND: %v", p.ra.log)
	}
	p.must(p.a.Item(id, []byte{3}, p.now))
	p.pump()
	if err := p.b.Consume(Callee, id, 5, p.now); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("consume more: %v", err)
	}
	if err := p.b.Consume(Callee, id, 0, p.now); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("consume 0: %v", err)
	}
	p.must(p.a.End(id, p.now))
	p.pump()
	if !p.rb.has(EventRequestEnd) {
		t.Fatalf("b: %v", p.rb.log)
	}
	if err := p.a.Item(id, nil, p.now); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("item after END: %v", err)
	}
	if err := p.a.End(id, p.now); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("second END: %v", err)
	}
	p.must(p.b.Reply(id, 0, nil, p.now))
	p.pump()
	if len(p.ra.results) != 1 || p.ra.results[0].Status != StatusOK {
		t.Fatalf("a: %v", p.ra.log)
	}
}

func TestReplyStream(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	id := streamCall(p)
	for i := 0; i < 4; i++ {
		p.must(p.b.RItem(id, []byte{byte(i)}, p.now))
		p.pump()
	}
	if err := p.b.RItem(id, []byte{9}, p.now); !errors.Is(err, ErrWouldBlock) {
		t.Fatalf("no credit: %v", err)
	}
	p.must(p.a.Consume(Caller, id, 4, p.now))
	p.pump()
	p.must(p.b.RItem(id, []byte{9}, p.now))
	p.pump()
	if len(p.ra.items) != 5 || !p.ra.items[0].Reply {
		t.Fatalf("a items: %v", p.ra.log)
	}
	p.must(p.b.Reply(id, 0, nil, p.now))
	p.pump()
	if len(p.ra.results) != 1 {
		t.Fatalf("a: %v", p.ra.log)
	}
}

func TestStreamingUnsupported(t *testing.T) {
	cfg := defaultConfig()
	cfg.StreamWindow = 0
	p := newPair(t, cfg, defaultFacts())
	p.open()
	id := streamCall(p)
	if err := p.a.Item(id, nil, p.now); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("item: %v", err)
	}
	if p.a.Peer().StreamingUsed {
		t.Fatal("streaming used")
	}
}

func TestCancelDropsStreamMessages(t *testing.T) {
	p := newPair(t, defaultConfig(), defaultFacts())
	p.open()
	id := streamCall(p)
	p.must(p.a.Item(id, []byte{1}, p.now)) // not yet taken
	p.must(p.a.Cancel(id, p.now))
	p.pump()
	if len(p.rb.items) != 0 || !p.rb.has(EventCallCancelled) {
		t.Fatalf("b: %v", p.rb.log)
	}
}
