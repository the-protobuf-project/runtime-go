package link_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func TestNoCommonCodecAndDifferentNames(t *testing.T) {
	p := newPairCfg(t, cfg(link.WithCodecs(link.Raw)), cfg(link.WithCodecs(link.JSON)))
	if err := p.a.Publish(ctx(t), topic, []byte("x")); !errors.Is(err, link.ErrNoCodec) {
		t.Fatalf("a payload with no common codec: %v", err)
	}
	if err := p.a.Publish(ctx(t), topic, nil); err != nil {
		t.Fatalf("an empty payload needs no codec: %v", err)
	}
	var seen bool
	for len(p.a.Events()) > 0 {
		if (<-p.a.Events()).Kind == link.EventNoCommonCodec { // always read: the loop ends when the events are gone
			seen = true
		}
	}
	if !seen {
		t.Fatal("no EventNoCommonCodec")
	}

	q := newPairCfg(t, link.NewConfig(link.WithNames(link.Names{Count: 3, Digests: []uint32{0, 1, 2, 3}}, 0)),
		link.NewConfig(link.WithNames(link.Names{Count: 3, Digests: []uint32{0, 1, 2, 4}}, 0)))
	if err := q.a.Publish(ctx(t), topic, []byte("x")); !errors.Is(err, link.ErrUnknownID) {
		t.Fatalf("tables that differ: %v", err)
	}
	if got := q.a.Info().AgreedNames; got != 0 {
		t.Fatalf("agreed names %d", got)
	}
}

func TestTooLargeAndBadArguments(t *testing.T) {
	p := newPair(t, cfg(link.WithMaxMessage(100)))
	if err := p.a.Publish(ctx(t), topic, make([]byte, 101)); !errors.Is(err, link.ErrTooLarge) {
		t.Fatalf("101 bytes: %v", err)
	}
	if err := p.a.Publish(ctx(t), link.Topic{ID: 32, Channel: 9}, nil); !errors.Is(err, link.ErrInvalidArgument) {
		t.Fatalf("a channel that is not there: %v", err)
	}
	if err := p.a.Publish(ctx(t), link.Topic{ID: 99, Channel: 1}, nil); !errors.Is(err, link.ErrUnknownID) {
		t.Fatalf("an id above the table: %v", err)
	}
	if err := p.a.Publish(ctx(t), topic, 42); !errors.Is(err, link.ErrInvalidArgument) {
		t.Fatalf("the raw codec encodes bytes only: %v", err)
	}
	c, cancel := context.WithCancel(ctx(t))
	cancel()
	if err := p.a.Publish(c, topic, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled context: %v", err)
	}
	if _, err := p.a.Subscribe(ctx(t), link.Topic{ID: 5, Channel: 1}); !errors.Is(err, link.ErrInvalidArgument) {
		t.Fatalf("Subscribe to an id below 32: %v", err)
	}
}

func TestSubscriptionsEndWithTheirContextAndEachGetsTheMessage(t *testing.T) {
	p := newPair(t, cfg())
	c1, cancel := context.WithCancel(ctx(t))
	s1, _ := p.b.Subscribe(c1, topic)
	s2, _ := p.b.Subscribe(ctx(t), topic)
	if err := p.a.Publish(ctx(t), topic, []byte("m")); err != nil {
		t.Fatal(err)
	}
	for i, s := range []<-chan link.Message{s1, s2} {
		select {
		case m := <-s:
			if string(m.Bytes()) != "m" {
				t.Fatalf("subscriber %d got %q", i, m.Bytes())
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("subscriber %d got nothing", i)
		}
	}
	cancel()
	select {
	case _, ok := <-s1:
		if ok {
			t.Fatal("a message after the end of the context")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the channel was not closed")
	}
}

func TestStartRefusesWhatTheCoreRefusesAndClosesAnOwnedTransport(t *testing.T) {
	defer goleak.VerifyNone(t)
	w := memory.NewWire()
	defer w.Close()
	if _, err := link.Start(w.A(), link.NewConfig(link.WithChannels(99)), link.Owned); !errors.Is(err, link.ErrInvalidArgument) {
		t.Fatalf("got %v", err)
	}
	if err := w.A().Send(ctx(t), []byte{0}); !errors.Is(err, memory.ErrClosed) {
		t.Fatalf("the owned end of a refused start was left open: %v", err)
	}
	if _, err := link.Start(w.B(), link.NewConfig(link.WithMaxPacket(5)), link.Borrowed); !errors.Is(err, link.ErrInvalidArgument) {
		t.Fatalf("got %v", err)
	}
	if err := w.B().Send(ctx(t), []byte{0}); err != nil {
		t.Fatalf("a borrowed end of a refused start was closed: %v", err)
	}
	if _, err := link.Start(nil, link.Config{}, link.Owned); !errors.Is(err, link.ErrInvalidArgument) {
		t.Fatalf("no transport: %v", err)
	}
}

func TestMemoryRequireRefusesBeforeStart(t *testing.T) {
	w := memory.NewWire(memory.WithImpairment(memory.Mild(1)))
	defer w.Close()
	_, err := memory.Use(w.A(), cfg(), memory.WithRequire(transport.Reliable))
	var miss *transport.MissingError
	if !errors.As(err, &miss) || !errors.Is(err, link.ErrUnsupported) {
		t.Fatalf("got %v", err)
	}
}

func TestUnitSizeChangeAndFaultOfTheTransport(t *testing.T) {
	p := newPair(t, cfg())
	p.wire.SetUnitSize(60)
	big := make([]byte, 300)
	sub, _ := p.b.Subscribe(ctx(t), acked)
	// Nothing in flight, so the new size loses no session; the owners read the change
	// before the next send (the link has no way to say that it did, so a short wait).
	time.Sleep(100 * time.Millisecond)
	if err := p.a.Publish(ctx(t), acked, big); err != nil { // fragmented to the new size
		t.Fatal(err)
	}
	if m := <-sub; len(m.Bytes()) != 300 {
		t.Fatalf("got %d bytes", len(m.Bytes()))
	}
	// A transport that cannot send ends the session: the link says so and waits for the next Up.
	p.wire.SetUnitSize(10) // below the minimum unit of 20 bytes: the core refuses it, which is a fault
	deadline := time.Now().Add(5 * time.Second)
	var fault bool
	for !fault && time.Now().Before(deadline) {
		select {
		case e := <-p.a.Events():
			fault = e.Kind == link.EventTransportFault
		case <-time.After(10 * time.Millisecond):
		}
	}
	if !fault {
		t.Fatal("no EventTransportFault after a unit size that the core refuses")
	}
	for p.a.State() == link.StateOpen && time.Now().Before(deadline) { // the state follows the event
		time.Sleep(time.Millisecond)
	}
	if p.a.State() == link.StateOpen || p.a.Counters().Get(core.SessionsLost) == 0 {
		t.Fatalf("the session was not lost: state %v", p.a.State())
	}
}

func TestWaitOpenIsLeftByItsContext(t *testing.T) {
	defer goleak.VerifyNone(t)
	w := memory.NewWire()
	defer w.Close()
	l, err := memory.Use(w.A(), cfg()) // the other end never speaks
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	c, cancel := context.WithTimeout(ctx(t), 50*time.Millisecond)
	defer cancel()
	if err := l.WaitOpen(c); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
}
