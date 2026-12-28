package linktelemetry_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	linktelemetry "github.com/the-protobuf-project/runtime-go/link/telemetry"
	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/telemetry"
	"github.com/the-protobuf-project/runtime-go/telemetry/recorder"
)

// spy is a tracer that keeps every attribute and event name of every span, over the recorder.
type spy struct {
	telemetry.Tracer
	mu   sync.Mutex
	seen []string
}

func (s *spy) Start(ctx context.Context, name string, o ...telemetry.SpanOption) (context.Context, telemetry.Span) {
	ctx, sp := s.Tracer.Start(ctx, name, o...)
	cfg := telemetry.NewSpanConfig(o...)
	s.note(cfg.Attributes)
	return ctx, spySpan{sp, s}
}

func (s *spy) note(attrs map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, v := range attrs {
		s.seen = append(s.seen, k+"="+fmt.Sprint(v))
	}
}

type spySpan struct {
	telemetry.Span
	s *spy
}

func (p spySpan) SetAttribute(k string, v any) {
	p.s.note(map[string]any{k: v})
	p.Span.SetAttribute(k, v)
}
func (p spySpan) AddEvent(name string) {
	p.s.note(map[string]any{"event": name})
	p.Span.AddEvent(name)
}

// TestTwoLinksOneCall: a call over a memory pair, each end with its adapter; the two spans share link.call.key,
// the spans end, and no payload byte is in any attribute (T5, T11).
func TestTwoLinksOneCall(t *testing.T) {
	recA, recB := recorder.New(), recorder.New()
	sa := &spy{Tracer: recA}
	sigA := recA.Signals()
	sigA.Tracer = sa
	adA := linktelemetry.New(sigA, "memory", nil)
	adB := linktelemetry.New(recB.Signals(), "memory", nil)
	cfg := func(ad *linktelemetry.Adapter) link.Config {
		return link.NewConfig(link.WithNames(link.Names{Count: 40}, 0), link.WithTrace(ad, trace.DefaultMask))
	}
	w := memory.NewWire()
	defer w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	a, err := memory.Connect(ctx, w.A(), cfg(adA))
	if err != nil {
		t.Fatal(err)
	}
	b, err := memory.Connect(ctx, w.B(), cfg(adB))
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range []link.Link{a, b} {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatal(err)
		}
	}
	m := link.Method{ID: 40, Channel: 3}
	stop, err := b.Serve(m, func(context.Context, link.Request) (any, error) { return []byte("pong-A5A5A5"), nil })
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	var got []byte
	if err := a.Call(ctx, m, []byte("ping-A5A5A5"), &got); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if s := recB.Span("link.serve"); s != nil && s.Ended() {
			break
		}
	}
	_ = a.Close()
	_ = b.Close()
	adA.Close()
	adB.Close()
	c, s := recA.Span("link.call"), recB.Span("link.serve")
	if c == nil || s == nil || !c.Ended() || !s.Ended() {
		t.Fatalf("spans: client %v server %v", c, s)
	}
	if c.Attr("link.call.key") == nil || c.Attr("link.call.key") != s.Attr("link.call.key") {
		t.Errorf("keys %v and %v", c.Attr("link.call.key"), s.Attr("link.call.key"))
	}
	if c.Attr("outcome") != "ok" || s.Attr("outcome") != "ok" || c.Attr("rpc.method") != "id:40" {
		t.Errorf("outcomes %v %v method %v", c.Attr("outcome"), s.Attr("outcome"), c.Attr("rpc.method"))
	}
	if strings.Contains(strings.Join(sa.seen, " "), "A5A5A5") {
		t.Errorf("a payload byte is in an attribute: %v", sa.seen)
	}
}
