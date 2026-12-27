package link_test

import (
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
)

// next reads one message of a subscription or fails the test.
func next[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: nothing arrived", what)
	}
	panic("unreachable")
}

func TestTwoTypedSubscribersEachGetEveryMessage(t *testing.T) {
	p := newPairCfg(t, cfg(link.WithCodecs(link.JSON)), cfg(link.WithCodecs(link.JSON)))
	c := ctx(t)
	s1, err := link.Subscribe[string](c, p.b, topic)
	if err != nil {
		t.Fatal(err)
	}
	s2, _ := link.Subscribe[string](c, p.b, topic)
	raw, _ := p.b.Subscribe(c, topic)
	for _, w := range []string{"one", "two"} {
		if err := link.Publish(c, p.a, topic, w); err != nil {
			t.Fatal(err)
		}
		if got := next(t, s1, "typed 1"); got != w {
			t.Fatalf("typed 1 got %q, want %q", got, w)
		}
		if got := next(t, s2, "typed 2"); got != w {
			t.Fatalf("typed 2 got %q, want %q", got, w)
		}
		if m := next(t, raw, "raw"); string(m.Bytes()) != "\""+w+"\"" {
			t.Fatalf("raw got %q", m.Bytes())
		}
	}
}

func TestSubscribersDoNotShareTheirBytes(t *testing.T) {
	p := newPair(t, cfg())
	c := ctx(t)
	s1, _ := p.b.Subscribe(c, topic)
	s2, _ := p.b.Subscribe(c, topic)
	if err := p.a.Publish(c, topic, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	m1 := next(t, s1, "first")
	m1.Bytes()[0] = 'X' // the first subscriber owns what it got
	if got := string(next(t, s2, "second").Bytes()); got != "abc" {
		t.Fatalf("the second subscriber saw the change of the first: %q", got)
	}
}

// A subscriber with no room delays an acknowledged message for all: it is answered BUSY
// and sent again to everyone, so nobody loses it and nobody gets it twice.
func TestSlowSubscriberDelaysAnAcknowledgedMessageForAll(t *testing.T) {
	p := newPair(t, cfg(link.WithSubscribeBuffer(1)))
	c := ctx(t)
	slow, _ := p.b.Subscribe(c, acked)
	fast, _ := p.b.Subscribe(c, acked)
	const n = 12
	published := make(chan error, 1)
	go func() {
		for i := range n {
			if err := p.a.Publish(c, acked, []byte{byte(i)}); err != nil {
				published <- err
				return
			}
		}
		published <- nil
	}()
	for i := range n {
		if got := next(t, fast, "fast").Bytes()[0]; got != byte(i) {
			t.Fatalf("the fast subscriber got %d where %d was due", got, i)
		}
		time.Sleep(5 * time.Millisecond) // the slow one reads after the fast one has the message
		if got := next(t, slow, "slow").Bytes()[0]; got != byte(i) {
			t.Fatalf("the slow subscriber got %d where %d was due", got, i)
		}
	}
	if err := <-published; err != nil {
		t.Fatal(err)
	}
	if p.b.Counters().Get(core.RefusedBusy) == 0 {
		t.Fatal("a queue of one never said BUSY")
	}
	select {
	case m := <-fast:
		t.Fatalf("a second copy for the fast subscriber: %v", m.Bytes())
	case m := <-slow:
		t.Fatalf("a second copy for the slow subscriber: %v", m.Bytes())
	case <-time.After(100 * time.Millisecond):
	}
}

// A best-effort message goes to each subscriber that has room; the full one loses its copy.
func TestBestEffortMessageIsLostOnlyByTheFullSubscriber(t *testing.T) {
	p := newPair(t, cfg(link.WithSubscribeBuffer(2)))
	c := ctx(t)
	idle, _ := p.b.Subscribe(c, topic) // never reads
	live, _ := p.b.Subscribe(c, topic)
	for i := range 3 {
		if err := p.a.Publish(c, topic, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
		if got := next(t, live, "live").Bytes()[0]; got != byte(i) {
			t.Fatalf("the live subscriber got %d where %d was due", got, i)
		}
	}
	if len(idle) != 2 {
		t.Fatalf("the idle subscriber holds %d messages, want its 2 places full", len(idle))
	}
	if a, b := next(t, idle, "idle").Bytes()[0], next(t, idle, "idle").Bytes()[0]; a != 0 || b != 1 {
		t.Fatalf("the idle subscriber kept %d and %d, want the first two", a, b)
	}
}
