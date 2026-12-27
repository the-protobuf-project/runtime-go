package link_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/memory"
)

func TestCloseIsIdempotentConcurrentAndLeavesNothing(t *testing.T) {
	p := newPair(t, cfg())
	sub, _ := p.a.Subscribe(ctx(t), topic)
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := p.a.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if err := p.a.Close(); err != nil {
		t.Fatal(err)
	}
	if p.a.State() != link.StateClosed {
		t.Fatalf("state %v", p.a.State())
	}
	if _, ok := <-sub; ok {
		t.Fatal("the subscription is not closed")
	}
	for range p.a.Events() { // drains and ends: the channel is closed
	}
	c := ctx(t)
	if err := p.a.Publish(c, topic, nil); !errors.Is(err, link.ErrClosed) {
		t.Fatalf("Publish: %v", err)
	}
	if _, err := p.a.Subscribe(c, topic); !errors.Is(err, link.ErrClosed) {
		t.Fatalf("Subscribe: %v", err)
	}
	if err := p.a.WaitOpen(c); !errors.Is(err, link.ErrClosed) {
		t.Fatalf("WaitOpen: %v", err)
	}
	if _, err := p.a.Serve(method, nil); !errors.Is(err, link.ErrClosed) {
		t.Fatalf("Serve: %v", err)
	}
	if err := p.a.Call(c, method, nil, nil); !errors.Is(err, link.ErrClosed) {
		t.Fatalf("Call: %v", err)
	}
	// The peer was told: its session ends with the cause CLOSE received.
	deadline := time.Now().Add(5 * time.Second)
	for p.b.State() == link.StateOpen && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if p.b.State() == link.StateOpen {
		t.Fatal("the peer never saw the CLOSE")
	}
}

func TestCloseBeforeAndWithoutASession(t *testing.T) {
	defer goleak.VerifyNone(t)
	w := memory.NewWire()
	defer w.Close()
	a, err := memory.Connect(context.Background(), w.A(), cfg()) // the other end is never read: HELLO state
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	if st := a.State(); st != link.StateHello {
		t.Fatalf("state %v", st)
	}
	c, cancel := context.WithTimeout(ctx(t), 50*time.Millisecond)
	defer cancel()
	if err := a.WaitOpen(c); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitOpen: %v", err)
	}
	if err := a.Publish(ctx(t), topic, nil); !errors.Is(err, link.ErrNotOpen) {
		t.Fatalf("Publish before OPEN: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	for range 20 { // and a start that is closed at once
		l, err := memory.Connect(context.Background(), memory.NewWire().A(), cfg())
		if err != nil {
			t.Fatal(err)
		}
		_ = l.Close()
	}
}

func TestCloseOfTheCallerEndsCallAndHandler(t *testing.T) {
	p := newPair(t, cfg())
	w := newWaiting()
	stop, _ := p.b.Serve(method, w.handle)
	defer stop()
	errc := make(chan error, 1)
	go func() { _, err := link.Call[raw, raw](ctx(t), p.a, method, nil); errc <- err }()
	<-w.entered
	_ = p.a.Close()
	if err := within(t, errc); !errors.Is(err, link.ErrClosed) {
		t.Fatalf("caller got %v, want ErrClosed", err)
	}
	if cause := within(t, w.cause); !isUnavailable(cause) {
		t.Fatalf("the handler of a peer that closed learned %v", cause)
	}
}

func TestCloseOfTheServingSideEndsTheCaller(t *testing.T) {
	p := newPair(t, cfg())
	w := newWaiting()
	stop, _ := p.b.Serve(method, w.handle)
	defer stop()
	errc := make(chan error, 1)
	go func() { _, err := link.Call[raw, raw](ctx(t), p.a, method, nil); errc <- err }()
	<-w.entered
	_ = p.b.Close()
	if cause := within(t, w.cause); !errors.Is(cause, link.ErrClosed) {
		t.Fatalf("handler learned %v, want ErrClosed", cause)
	}
	if err := within(t, errc); !isUnavailable(err) {
		t.Fatalf("caller got %v, want UNAVAILABLE", err)
	}
}

func TestCloseInTheMiddleOfStreamsAndASend(t *testing.T) {
	p := newJSONPair(t, link.WithMaxCalls(1))
	why := blockedStream(t, p.b)
	s, _ := link.CallServerStream[item, item](ctx(t), p.a, stream, item{})
	if _, err := s.Recv(ctx(t)); err != nil {
		t.Fatal(err)
	}
	queued := make(chan error, 1)
	go func() {
		_, err := link.Call[item, item](ctx(t), p.a, link.Method{ID: 46, Channel: 1}, item{})
		queued <- err
	}()
	reading := make(chan error, 1)
	go func() {
		var err error
		for _, err = range s.All(ctx(t)) { // the reader is slow: the window is full
			time.Sleep(10 * time.Millisecond)
			if err != nil {
				break
			}
		}
		reading <- err
	}()
	time.Sleep(100 * time.Millisecond)
	_ = p.a.Close()
	for name, ch := range map[string]chan error{"queued call": queued, "reader": reading} {
		if err := within(t, ch); !errors.Is(err, link.ErrClosed) {
			t.Errorf("%s got %v, want ErrClosed", name, err)
		}
	}
	if cause := within(t, why); !isUnavailable(cause) {
		t.Fatalf("the sending handler of the peer learned %v", cause)
	}
}

func TestCloseFromAHandler(t *testing.T) {
	p := newPair(t, cfg())
	closed := make(chan error, 1)
	stop, _ := p.b.Serve(method, func(context.Context, link.Request) (any, error) {
		closed <- p.b.Close()
		return raw{}, nil
	})
	defer stop()
	_ = p.a.Call(ctx(t), method, nil, nil) // the answer may be lost with the link: either result is fine
	if err := within(t, closed); err != nil {
		t.Fatal(err)
	}
	if err := p.b.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCloseClosesOwnedAndLeavesBorrowedTransports(t *testing.T) {
	defer goleak.VerifyNone(t)
	w := memory.NewWire()
	defer w.Close()
	owned, err := memory.Connect(context.Background(), w.A(), cfg())
	if err != nil {
		t.Fatal(err)
	}
	borrowed, err := memory.Use(w.B(), cfg())
	if err != nil {
		t.Fatal(err)
	}
	if err := owned.WaitOpen(ctx(t)); err != nil {
		t.Fatal(err)
	}
	_ = borrowed.Close()
	if err := w.B().Send(ctx(t), []byte{0}); err != nil {
		t.Fatalf("a borrowed end was closed: %v", err)
	}
	_ = owned.Close()
	if err := w.A().Send(ctx(t), []byte{0}); !errors.Is(err, memory.ErrClosed) {
		t.Fatalf("an owned end was not closed: %v", err)
	}
	if got := owned.Counters().Get(core.SessionsOpened); got != 1 {
		t.Fatalf("sessions opened: %d", got)
	}
}
