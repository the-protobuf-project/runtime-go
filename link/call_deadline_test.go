package link_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

func TestDeadlineEndsHandlerAndCaller(t *testing.T) {
	p := newPair(t, cfg())
	w := newWaiting()
	stop, _ := p.b.Serve(method, w.handle)
	defer stop()
	c, cancel := context.WithTimeout(ctx(t), 300*time.Millisecond)
	defer cancel()
	_, err := link.Call[raw, raw](c, p.a, method, nil)
	var se *link.StatusError
	if !errors.As(err, &se) || se.Code != link.CodeDeadlineExceeded || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("caller got %v", err)
	}
	req := <-w.entered
	if req.Deadline <= 0 || req.Deadline > 300*time.Millisecond {
		t.Fatalf("the handler saw a deadline of %v", req.Deadline)
	}
	if cause := within(t, w.cause); !errors.Is(cause, context.DeadlineExceeded) && !errors.Is(cause, context.Canceled) {
		t.Fatalf("handler cause %v", cause)
	}
}

func TestDeadlineOfMethodConfigAndLongContext(t *testing.T) {
	p := newPair(t, cfg(func(c *link.Config) { c.Deadline = 7 * time.Second }))
	seen := make(chan time.Duration, 4)
	stop, _ := p.b.Serve(method, func(_ context.Context, r link.Request) (any, error) { seen <- r.Deadline; return raw{}, nil })
	defer stop()
	call := func(c context.Context, m link.Method) time.Duration {
		t.Helper()
		if _, err := link.Call[raw, raw](c, p.a, m, nil); err != nil {
			t.Fatal(err)
		}
		return <-seen
	}
	if d := call(context.Background(), method); d > 7*time.Second || d < 6*time.Second {
		t.Fatalf("the config deadline: %v", d)
	}
	m := method
	m.Deadline = 3 * time.Second
	if d := call(context.Background(), m); d > 3*time.Second || d < 2*time.Second {
		t.Fatalf("the method deadline: %v", d)
	}
	long, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	if d := call(long, method); d != link.MaxDeadline && d != link.MaxDeadline-time.Millisecond {
		t.Fatalf("an hour is held to %v, got %v", link.MaxDeadline, d)
	}
}

func TestDeadlineAlreadyPassedSendsNothing(t *testing.T) {
	p := newPair(t, cfg())
	var ran sync.WaitGroup
	ran.Add(1)
	stop, _ := p.b.Serve(method, func(context.Context, link.Request) (any, error) { ran.Done(); return raw{}, nil })
	defer stop()
	c, cancel := context.WithDeadline(ctx(t), time.Now().Add(-time.Second))
	defer cancel()
	if _, err := link.Call[raw, raw](c, p.a, method, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if got, err := link.Call[raw, raw](ctx(t), p.a, method, nil); err != nil || got != nil {
		t.Fatal(got, err)
	}
	ran.Wait() // the handler ran once, for the second call only
}
