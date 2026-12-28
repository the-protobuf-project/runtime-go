package link_test

import (
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// sink is a hook that keeps what it gets; the owner goroutine calls it.
type sink struct {
	mu     sync.Mutex
	events []trace.Event
}

func (s *sink) Trace(e trace.Event) {
	s.mu.Lock()
	s.events = append(s.events, e)
	s.mu.Unlock()
}

func (s *sink) get() []trace.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]trace.Event(nil), s.events...)
}

func TestTraceStampsAtNs(t *testing.T) {
	s := &sink{}
	p := newPair(t, cfg(link.WithTrace(s, trace.Session)))
	got := s.get()
	// both ends share the hook: the two events carry the one session key, swapped
	if len(got) != 2 || got[0].Code != trace.SessionOpen || got[0].AtNs <= 0 || got[0].MyNonce == 0 ||
		got[0].MyNonce != got[1].PeerNonce || got[0].PeerNonce != got[1].MyNonce {
		t.Fatalf("events %+v", got)
	}
	if now := trace.Now(); now < got[0].AtNs {
		t.Fatalf("the stamp %d is after now (%d)", got[0].AtNs, now)
	}
	_ = p
}

func TestTraceOffByDefault(t *testing.T) {
	s := &sink{}
	newPair(t, cfg(link.WithTrace(s, 0)))
	newPair(t, cfg(link.WithTrace(nil, trace.AllMask)))
	if got := s.get(); len(got) != 0 {
		t.Fatalf("a mask of 0 gave %d events", len(got))
	}
}

func TestTracePanicIsContained(t *testing.T) {
	boom := trace.TracerFunc(func(trace.Event) { panic("hook") })
	p := newPair(t, cfg(link.WithTrace(boom, trace.Session)))
	select {
	case e := <-p.a.Events():
		for e.Kind != link.EventTraceFault {
			e = <-p.a.Events()
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no EventTraceFault")
	}
	if p.a.State() != link.StateOpen {
		t.Fatalf("the link did not go on: %v", p.a.State())
	}
}
