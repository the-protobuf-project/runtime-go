package mqtt_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

var heldTopic = link.Topic{ID: 44, Channel: 5}

// gate is a clock that a test can stop. The owner goroutine of a link reads its
// clock at every turn, so a stopped clock holds the link back: it takes no
// unit from the transport until the hold ends.
type gate struct {
	start time.Time
	mu    sync.Mutex
	stop  chan struct{} // non-nil while held
	hit   chan struct{}
}

func newGate() *gate { return &gate{start: time.Now(), hit: make(chan struct{}, 1)} }

// now is the Clock of the link: milliseconds, never 0, and it waits while held.
func (g *gate) now() uint64 {
	g.mu.Lock()
	stop := g.stop
	g.mu.Unlock()
	if stop != nil {
		select {
		case g.hit <- struct{}{}:
		default:
		}
		<-stop
	}
	return uint64(time.Since(g.start).Milliseconds()) + 1
}

// hold makes the next reading of the clock wait; release ends it.
func (g *gate) hold() {
	g.mu.Lock()
	g.stop = make(chan struct{})
	g.mu.Unlock()
}

// release ends a hold, and does nothing when there is none.
func (g *gate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stop != nil {
		close(g.stop)
		g.stop = nil
	}
}

// puback reads how many PUBLISH packets the broker sent to the end and how many it acknowledged.
func puback(s *side) (in, out int) {
	s.w.mu.Lock()
	defer s.w.mu.Unlock()
	return s.w.PubsIn, s.w.PubacksOut
}

// TestPubackWaitsForTheLink: the PUBACK of a received PUBLISH leaves only after
// the link took the unit (spec.md 4.7). The clock of the host's link is stopped,
// so its owner takes nothing; units pile up at the host's relay, and no PUBACK
// crosses it until the hold ends. Then every unit is acknowledged and delivered.
func TestPubackWaitsForTheLink(t *testing.T) {
	b := startBroker(t)
	g := newGate()
	hostCfg := cfg()
	hostCfg.Clock = g.now
	e := openEndsWith(t, b, "dev-001", hostCfg, nil, nil)
	t.Cleanup(g.release) // runs before the Close of the ends: a failed test must not leave the owner stopped
	got, err := link.Subscribe[[]byte](bg, e.h, heldTopic)
	if err != nil {
		t.Fatal(err)
	}
	send := func(msg string) {
		c, cancel := context.WithTimeout(bg, 10*time.Second)
		defer cancel()
		if err := link.Publish(c, e.d, heldTopic, []byte(msg)); err != nil {
			t.Fatal(err)
		}
	}
	g.hold()
	send("first") // wakes the owner of the host: it takes this unit, then stops at the clock
	select {
	case <-g.hit:
	case <-time.After(10 * time.Second):
		t.Fatal("the owner of the host never read the clock")
	}
	eventually(t, "the taken unit acknowledged", func() bool { in, out := puback(e.hs); return in == out })
	_, base := puback(e.hs)
	for _, m := range []string{"second", "third", "fourth"} {
		send(m)
	}
	eventually(t, "the held units at the relay of the host", func() bool { in, _ := puback(e.hs); return in >= base+3 })
	time.Sleep(500 * time.Millisecond) // a PUBACK that was going to be sent early would be seen by now
	if in, out := puback(e.hs); out != base || in < base+3 {
		t.Fatalf("while the link took nothing: %d PUBLISH arrived, %d PUBACK left, %d before the hold", in, out, base)
	}
	g.release()
	eventually(t, "every unit acknowledged after the hold", func() bool { in, out := puback(e.hs); return in == out && out >= base+3 })
	for _, want := range []string{"first", "second", "third", "fourth"} {
		select {
		case v := <-got:
			if string(v) != want {
				t.Fatalf("delivered %q, want %q", v, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%q was never delivered", want)
		}
	}
}
