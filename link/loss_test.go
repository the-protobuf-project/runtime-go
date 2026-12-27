package link_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
)

// cut takes the wire down and waits until both links report the loss.
func (p *pair) cut(t *testing.T) {
	t.Helper()
	p.wire.Cut()
	deadline := time.Now().Add(5 * time.Second)
	for p.a.State() == link.StateOpen || p.b.State() == link.StateOpen {
		if time.Now().After(deadline) {
			t.Fatal("the session survived a cut wire")
		}
		time.Sleep(time.Millisecond)
	}
}

func (p *pair) reopen(t *testing.T) {
	t.Helper()
	p.wire.Restore()
	for _, l := range []link.Link{p.a, p.b} {
		if err := l.WaitOpen(ctx(t)); err != nil {
			t.Fatalf("no new session: %v", err)
		}
	}
}

func isUnavailable(err error) bool { return errors.Is(err, link.ErrUnavailable) }

func TestLossInTheMiddleOfACall(t *testing.T) {
	p := newPair(t, cfg())
	w := newWaiting()
	stop, _ := p.b.Serve(method, w.handle)
	defer stop()
	errc := make(chan error, 1)
	go func() { _, err := link.Call[raw, raw](ctx(t), p.a, method, nil); errc <- err }()
	<-w.entered
	p.cut(t)
	if err := within(t, errc); !isUnavailable(err) {
		t.Fatalf("caller got %v, want UNAVAILABLE", err)
	}
	if cause := within(t, w.cause); !isUnavailable(cause) {
		t.Fatalf("handler learned %v, want UNAVAILABLE", cause)
	}
	if p.a.Counters().Get(core.SessionsLost) == 0 {
		t.Fatal("not counted")
	}
	p.reopen(t)
	// Handlers and subscriptions are the program's, not the session's: they survive.
	stop2, _ := p.b.Serve(method2, func(context.Context, link.Request) (any, error) { return []byte("again"), nil })
	defer stop2()
	if got, err := link.Call[raw, raw](ctx(t), p.a, method2, nil); err != nil || string(got) != "again" {
		t.Fatalf("after the new session: %q %v", got, err)
	}
}

func TestLossWhileAnAcknowledgedPublishWaitsAndWhileASendIsQueued(t *testing.T) {
	p := newPair(t, cfg(link.WithSubscribeBuffer(1), link.WithMaxCalls(1)))
	c := ctx(t)
	if _, err := p.b.Subscribe(c, acked); err != nil { // never read: the second message is answered BUSY again and again
		t.Fatal(err)
	}
	if err := p.a.Publish(c, acked, []byte("fills the queue")); err != nil {
		t.Fatal(err)
	}
	pub := make(chan error, 1)
	go func() { pub <- p.a.Publish(c, acked, []byte("refused")) }()
	w := newWaiting()
	stop, _ := p.b.Serve(method, w.handle)
	defer stop()
	call := make(chan error, 1)
	go func() { _, err := link.Call[raw, raw](c, p.a, method, nil); call <- err }()
	<-w.entered
	queued := make(chan error, 1) // waits for the one call entry
	go func() { _, err := link.Call[raw, raw](c, p.a, link.Method{ID: 43, Channel: 1}, nil); queued <- err }()
	time.Sleep(100 * time.Millisecond)
	p.cut(t)
	for name, ch := range map[string]chan error{"publish": pub, "call": call, "queued call": queued} {
		if err := within(t, ch); !isUnavailable(err) {
			t.Errorf("%s got %v, want UNAVAILABLE", name, err)
		}
	}
}

func TestLossInTheMiddleOfStreams(t *testing.T) {
	p := newJSONPair(t)
	why := blockedStream(t, p.b)
	s, _ := link.CallServerStream[item, item](ctx(t), p.a, stream, item{})
	defer s.Close()
	if _, err := s.Recv(ctx(t)); err != nil {
		t.Fatal(err)
	}
	cs := link.Method{ID: 45, Channel: 3}
	stop, _ := link.ServeClientStream(p.b, cs, func(c context.Context, in *link.Receiver[item]) (item, error) {
		<-c.Done()
		return item{}, c.Err()
	})
	defer stop()
	up, err := link.OpenClientStream[item, item](ctx(t), p.a, cs)
	if err != nil {
		t.Fatal(err)
	}
	defer up.Close()
	sent := make(chan error, 1)
	go func() {
		for i := 0; ; i++ { // the server reads nothing: the window fills and Send waits
			if err := up.Send(ctx(t), item{i}); err != nil {
				sent <- err
				return
			}
		}
	}()
	time.Sleep(100 * time.Millisecond)
	p.cut(t)
	if err := within(t, sent); !isUnavailable(err) {
		t.Fatalf("a blocked Send got %v", err)
	}
	var last error
	for _, err := range s.All(ctx(t)) {
		last = err
	}
	if !isUnavailable(last) {
		t.Fatalf("the reader got %v", last)
	}
	if cause := within(t, why); !isUnavailable(cause) {
		t.Fatalf("the sending handler learned %v", cause)
	}
	if _, err := up.CloseAndRecv(ctx(t)); !isUnavailable(err) {
		t.Fatalf("CloseAndRecv: %v", err)
	}
}

func TestEventsTellOpenAndLoss(t *testing.T) {
	p := newPair(t, cfg())
	var kinds []link.EventKind
	var cause core.LostCause
	read := func() {
		for {
			select {
			case e := <-p.a.Events():
				kinds = append(kinds, e.Kind)
				if e.Kind == link.EventSessionLost {
					cause = e.Cause
				}
			default:
				return
			}
		}
	}
	read()
	p.cut(t)
	p.reopen(t)
	time.Sleep(20 * time.Millisecond)
	read()
	want := []link.EventKind{link.EventOpen, link.EventSessionLost, link.EventOpen}
	if len(kinds) != len(want) || kinds[0] != want[0] || kinds[1] != want[1] || kinds[2] != want[2] {
		t.Fatalf("events %v, want %v", kinds, want)
	}
	if cause != core.LostTransportDown {
		t.Fatalf("cause %v", cause)
	}
}
