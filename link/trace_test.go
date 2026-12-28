package link_test

import (
	"context"
	"strings"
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

// codes lists the codes of the events, to compare.
func codes(es []trace.Event) string {
	var out []string
	for _, e := range es {
		out = append(out, e.Code.String())
	}
	return strings.Join(out, " ")
}

// waitFor polls until the sink has an event of the code, or fails.
func (s *sink) waitFor(t *testing.T, code trace.Code) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		for _, e := range s.get() {
			if e.Code == code {
				return
			}
		}
	}
	t.Fatalf("no %v in %s", code, codes(s.get()))
}

// TestTraceOfACallThroughTheLink: the handler runs on a goroutine of the link layer, which reports its
// begin and end; the order at each end is that of tracing-events.md section 3.
func TestTraceOfACallThroughTheLink(t *testing.T) {
	sa, sb := &sink{}, &sink{}
	p := newPairCfg(t, cfg(link.WithTrace(sa, trace.DefaultMask)), cfg(link.WithTrace(sb, trace.DefaultMask)))
	stop, err := p.b.Serve(method, func(_ context.Context, r link.Request) (any, error) { return []byte("pong"), nil })
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	var got []byte
	if err := p.a.Call(ctx(t), method, []byte("ping"), &got); err != nil {
		t.Fatal(err)
	}
	sb.waitFor(t, trace.Done)
	if a := codes(sa.get()); a != "SESSION_OPEN START FIRST_OUT ACKED IN DONE" {
		t.Errorf("caller: %s", a)
	}
	if b := codes(sb.get()); b != "SESSION_OPEN IN HANDLER_BEGIN HANDLER_END REPLY_QUEUED FIRST_OUT ACKED DONE" {
		t.Errorf("callee: %s", b)
	}
	ea, eb := sa.get()[1], sb.get()[1] // START at the caller, IN at the callee
	if ea.CallID != eb.CallID || ea.MyNonce != eb.PeerNonce || int(ea.ID) != method.ID || int(eb.ID) != method.ID {
		t.Errorf("the key of the call differs: %+v and %+v", ea, eb)
	}
	for _, e := range sb.get() {
		if e.AtNs <= 0 {
			t.Errorf("%v has no stamp", e.Code)
		}
	}
}
