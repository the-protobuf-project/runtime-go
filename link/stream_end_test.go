package link_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

// blockedStream serves a server stream that sends until its call ends and
// reports why it ended.
func blockedStream(t *testing.T, l link.Link) <-chan error {
	t.Helper()
	why := make(chan error, 1)
	stop, err := link.ServeServerStream(l, stream, func(c context.Context, _ item, out *link.Sender[item]) error {
		for i := 0; ; i++ {
			if err := out.Send(c, item{i}); err != nil {
				why <- context.Cause(c)
				return err
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	return why
}

func TestClosingAStreamCancelsTheCall(t *testing.T) {
	p := newJSONPair(t)
	why := blockedStream(t, p.b)
	s, err := link.CallServerStream[item, item](ctx(t), p.a, stream, item{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recv(ctx(t)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if cause := within(t, why); !errors.Is(cause, context.Canceled) {
		t.Fatalf("the handler learned %v", cause)
	}
	if _, err := s.Recv(ctx(t)); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Recv after Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestContextOfAStreamEndsTheCallAndItsDeadlineToo(t *testing.T) {
	p := newJSONPair(t)
	why := blockedStream(t, p.b)
	c, cancel := context.WithCancel(ctx(t))
	s, err := link.CallServerStream[item, item](c, p.a, stream, item{})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if cause := within(t, why); !errors.Is(cause, context.Canceled) {
		t.Fatalf("cancel: handler learned %v", cause)
	}
	if _, rerr := s.Recv(ctx(t)); rerr == nil {
		t.Fatal("Recv of a cancelled stream returned no error")
	}
	// A deadline is the deadline of the whole call, streams included.
	d, cancel2 := context.WithTimeout(ctx(t), 250*time.Millisecond)
	defer cancel2()
	s2, err := link.CallServerStream[item, item](d, p.a, stream, item{})
	if err != nil {
		t.Fatal(err)
	}
	var last error
	for _, err := range s2.All(ctx(t)) {
		last = err
		time.Sleep(60 * time.Millisecond)
	}
	if !errors.Is(last, context.DeadlineExceeded) {
		t.Fatalf("the reader of an expired stream got %v", last)
	}
	if cause := within(t, why); !errors.Is(cause, context.DeadlineExceeded) && !errors.Is(cause, context.Canceled) {
		t.Fatalf("deadline: handler learned %v", cause)
	}
}

func TestRecvAndSendAreLeftByTheirContext(t *testing.T) {
	p := newJSONPair(t)
	stop, _ := link.ServeBidiStream(p.b, stream, func(c context.Context, in *link.Receiver[item], out *link.Sender[item]) error {
		<-c.Done()
		return nil
	})
	defer stop()
	s, err := link.OpenBidiStream[item, item](ctx(t), p.a, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, cancel := context.WithTimeout(ctx(t), 100*time.Millisecond)
	defer cancel()
	if _, err := s.Recv(c); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Recv: %v", err)
	}
	// The server reads nothing: the window fills and Send waits, until its context ends.
	c2, cancel2 := context.WithTimeout(ctx(t), 300*time.Millisecond)
	defer cancel2()
	var err2 error
	for i := 0; err2 == nil && i < 100; i++ {
		err2 = s.Send(c2, item{i})
	}
	if !errors.Is(err2, context.DeadlineExceeded) {
		t.Fatalf("Send: %v", err2)
	}
}

func TestStreamingOffIsUnsupported(t *testing.T) {
	for name, cfgs := range map[string][2]link.Config{
		"own window 0":  {cfg(link.WithStreamWindow(link.NoStreaming)), cfg()},
		"peer window 0": {cfg(), cfg(link.WithStreamWindow(link.NoStreaming))},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPairCfg(t, cfgs[0], cfgs[1])
			if _, err := p.a.OpenStream(ctx(t), stream, nil); !errors.Is(err, link.ErrUnsupported) {
				t.Fatalf("got %v", err)
			}
			if p.a.Info().StreamingUsed {
				t.Fatal("streaming used")
			}
		})
	}
}
