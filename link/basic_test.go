package link_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
)

func TestSessionOpens(t *testing.T) {
	p := newPair(t, cfg())
	if p.a.State() != link.StateOpen || p.b.State() != link.StateOpen {
		t.Fatalf("states %v %v", p.a.State(), p.b.State())
	}
	info := p.a.Info()
	if info.TxCodec != int(link.CodecRaw) || !info.StreamingUsed {
		t.Fatalf("info %+v", info)
	}
	if p.a.Counters().Get(core.SessionsOpened) != 1 {
		t.Fatalf("sessions opened %d", p.a.Counters().Get(core.SessionsOpened))
	}
}

func TestPublishBestEffortAndAcknowledged(t *testing.T) {
	p := newPair(t, cfg())
	c := ctx(t)
	best, err := p.b.Subscribe(c, topic)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := link.Subscribe[[]byte](c, p.b, acked)
	if err != nil {
		t.Fatal(err)
	}
	if err := link.Publish(c, p.a, topic, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := link.Publish(c, p.a, acked, []byte("two")); err != nil {
		t.Fatal(err)
	}
	if m := <-best; string(m.Bytes()) != "one" || m.Acknowledged {
		t.Fatalf("best-effort message %+v", m)
	}
	// An acknowledged publish returned nil, so the peer has it already.
	select {
	case got := <-ack:
		if string(got) != "two" {
			t.Fatalf("acknowledged message %q", got)
		}
	default:
		t.Fatal("publish returned nil before the peer had the message")
	}
}

func TestPublishWithNoSubscriberIsNoHandler(t *testing.T) {
	p := newPair(t, cfg())
	err := link.Publish(ctx(t), p.a, acked, []byte("x"))
	if !errors.Is(err, link.ErrUnimplemented) {
		t.Fatalf("got %v, want UNIMPLEMENTED", err)
	}
}

func TestCallAndServe(t *testing.T) {
	p := newPair(t, cfg())
	stop, err := link.Serve(p.b, method, func(_ context.Context, q []byte) ([]byte, error) {
		return append([]byte("echo "), q...), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	got, err := link.Call[[]byte, []byte](ctx(t), p.a, method, []byte("hi"))
	if err != nil || string(got) != "echo hi" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestCallWithNoHandlerIsUnimplemented(t *testing.T) {
	p := newPair(t, cfg())
	_, err := link.Call[[]byte, []byte](ctx(t), p.a, method, nil)
	var se *link.StatusError
	if !errors.As(err, &se) || se.Code != link.CodeUnimplemented || !errors.Is(err, link.ErrUnimplemented) {
		t.Fatalf("got %v", err)
	}
}

func TestDeadlineExpires(t *testing.T) {
	p := newPair(t, cfg())
	release := make(chan struct{})
	stop, _ := link.Serve(p.b, method, func(c context.Context, _ []byte) ([]byte, error) {
		select {
		case <-c.Done():
		case <-release:
		}
		return nil, nil
	})
	defer stop()
	defer close(release)
	c, cancel := context.WithTimeout(ctx(t), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := link.Call[[]byte, []byte](c, p.a, method, nil)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 2*time.Second {
		t.Fatalf("got %v after %v", err, time.Since(start))
	}
}
