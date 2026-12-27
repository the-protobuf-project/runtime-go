package link_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

type raw = []byte

// waiting is a handler that blocks until released or its call ends, and
// reports the cause of its context.
type waiting struct {
	entered chan link.Request
	release chan struct{}
	cause   chan error
}

func newWaiting() *waiting {
	return &waiting{entered: make(chan link.Request, 8), release: make(chan struct{}), cause: make(chan error, 8)}
}

func (w *waiting) handle(c context.Context, req link.Request) (any, error) {
	w.entered <- req
	select {
	case <-w.release:
		return []byte("late"), nil
	case <-c.Done():
		w.cause <- context.Cause(c)
		return nil, c.Err()
	}
}

func within(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("nothing happened within 5 seconds")
		return nil
	}
}

func TestCallerCancelSendsCancelAndHandlerLearnsWhy(t *testing.T) {
	for _, dir := range []string{"a calls b", "b calls a"} {
		t.Run(dir, func(t *testing.T) {
			p := newPair(t, cfg())
			caller, callee := p.a, p.b
			if dir == "b calls a" {
				caller, callee = p.b, p.a
			}
			w := newWaiting()
			stop, err := callee.Serve(method, w.handle)
			if err != nil {
				t.Fatal(err)
			}
			defer stop()
			c, cancel := context.WithCancel(ctx(t))
			errc := make(chan error, 1)
			go func() { _, err := link.Call[raw, raw](c, caller, method, nil); errc <- err }()
			<-w.entered
			cancel()
			if err := within(t, errc); !errors.Is(err, context.Canceled) {
				t.Fatalf("caller got %v, want context.Canceled", err)
			}
			if cause := within(t, w.cause); !errors.Is(cause, context.Canceled) {
				t.Fatalf("handler cause %v, want context.Canceled", cause)
			}
			// The link goes on: the next call is served.
			stop2, _ := callee.Serve(method2, func(context.Context, link.Request) (any, error) { return []byte("ok"), nil })
			defer stop2()
			if got, err := link.Call[raw, raw](ctx(t), caller, method2, nil); err != nil || string(got) != "ok" {
				t.Fatalf("after the cancel: %q %v", got, err)
			}
		})
	}
}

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

func TestStatusAndDetailTravel(t *testing.T) {
	p := newPair(t, cfg())
	stop, _ := p.b.Serve(method, func(context.Context, link.Request) (any, error) {
		return nil, &link.StatusError{Code: 5, Detail: []byte("no such sensor")}
	})
	defer stop()
	_, err := link.Call[raw, raw](ctx(t), p.a, method, nil)
	var se *link.StatusError
	if !errors.As(err, &se) || se.Code != 5 || string(se.Detail) != "no such sensor" {
		t.Fatalf("got %v", err)
	}
}

func TestFailingWithOKAndOtherErrorsAreInternal(t *testing.T) {
	p := newPair(t, cfg())
	results := []error{&link.StatusError{Code: link.CodeOK, Detail: []byte("x")}, errors.New("secret text"), nil}
	for i, e := range results[:2] {
		m := link.Method{ID: 40 + i, Channel: 3}
		stop, _ := p.b.Serve(m, func(context.Context, link.Request) (any, error) { return nil, e })
		t.Cleanup(stop)
		_, err := link.Call[raw, raw](ctx(t), p.a, m, nil)
		var se *link.StatusError
		if !errors.As(err, &se) || se.Code != link.CodeInternal || len(se.Detail) != 0 {
			t.Fatalf("case %d: got %v", i, err)
		}
	}
	m := link.Method{ID: 45, Channel: 3}
	stop, _ := p.b.Serve(m, func(context.Context, link.Request) (any, error) { panic("boom") })
	defer stop()
	if _, err := link.Call[raw, raw](ctx(t), p.a, m, nil); !errors.Is(err, &link.StatusError{Code: link.CodeInternal}) {
		t.Fatalf("a panic is INTERNAL: %v", err)
	}
}

func TestDuplicateServeIsRefusedAndStopFrees(t *testing.T) {
	p := newPair(t, cfg())
	h := func(context.Context, link.Request) (any, error) { return raw{}, nil }
	stop, err := p.b.Serve(method, h)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.b.Serve(method, h); !errors.Is(err, link.ErrInvalidArgument) {
		t.Fatalf("second Serve: %v", err)
	}
	if _, err := p.b.ServeStream(method, nil); !errors.Is(err, link.ErrInvalidArgument) {
		t.Fatalf("ServeStream of a served method: %v", err)
	}
	stop()
	stop()
	if _, err := p.b.Serve(method, h); err != nil {
		t.Fatalf("after stop: %v", err)
	}
	for _, bad := range []link.Method{{ID: 31, Channel: 1}, {ID: 40, Channel: 0}, {ID: 12288, Channel: 1}} {
		if _, err := p.b.Serve(bad, h); !errors.Is(err, link.ErrInvalidArgument) {
			t.Errorf("%+v: %v", bad, err)
		}
	}
}
