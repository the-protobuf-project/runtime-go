package mqtt_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

// events records what a binding tells the application.
type events struct {
	mu sync.Mutex
	ev []mqtt.Event
}

func (e *events) add(ev mqtt.Event) {
	e.mu.Lock()
	e.ev = append(e.ev, ev)
	e.mu.Unlock()
}

// count is how many events of the kind (and, when code is not 0xFF, of the code) were told.
func (e *events) count(k mqtt.EventKind, code int) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, ev := range e.ev {
		if ev.Kind == k && (code < 0 || int(ev.Code) == code) {
			n++
		}
	}
	return n
}

// side is one end of a test: its own relay to the broker, the packets that
// cross it, its counters and its events.
type side struct {
	px    *proxy
	w     *wire
	stats mqtt.Stats
	ev    events
}

func newSide(t *testing.T, b *broker) *side {
	s := &side{w: newWire()}
	s.px = newProxy(t, b.addr, s.w.tap)
	return s
}

// opts are the options of the end behind the relay.
func (s *side) opts(extra ...mqtt.Option) []mqtt.Option {
	return append([]mqtt.Option{mqtt.WithBroker(s.px.URL()), mqtt.WithStats(&s.stats), mqtt.WithOnEvent(s.ev.add),
		mqtt.WithReconnect(50*time.Millisecond, 400*time.Millisecond)}, extra...)
}

// eventually waits up to ten seconds for cond.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// sessions is how many sessions the link has opened.
func sessions(l link.Link) uint32 { return l.Counters().Get(core.SessionsOpened) }

// unavailable reports whether err is the status UNAVAILABLE of a lost session.
func unavailable(err error) bool {
	return errors.Is(err, &link.StatusError{Code: link.CodeUnavailable})
}

// ends are a device and a host over one broker, each behind a relay of its own.
type ends struct {
	d, h   link.Link
	host   *mqtt.Host
	ds, hs *side
}

// openEnds connects a device and a host, and waits for the first session.
func openEnds(t *testing.T, b *broker, id string, dopts, hopts []mqtt.Option) *ends {
	t.Helper()
	return openEndsWith(t, b, id, cfg(), dopts, hopts)
}

// openEndsWith is openEnds with the configuration of the host's links.
func openEndsWith(t *testing.T, b *broker, id string, hostCfg link.Config, dopts, hopts []mqtt.Option) *ends {
	t.Helper()
	e := &ends{ds: newSide(t, b), hs: newSide(t, b)}
	var err error
	if e.host, err = mqtt.Listen(bg, hostCfg, e.hs.opts(hopts...)...); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.host.Close() })
	if e.d, err = mqtt.Connect(bg, cfg(), e.ds.opts(append(dopts, mqtt.WithDeviceID(id))...)...); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.d.Close() })
	c, cancel := context.WithTimeout(bg, 20*time.Second)
	defer cancel()
	if e.h, _, err = e.host.Accept(c); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.h.Close() })
	for _, l := range []link.Link{e.d, e.h} {
		if err := l.WaitOpen(c); err != nil {
			t.Fatal(err)
		}
	}
	return e
}

// deviceAndHost is openEnds with the options of the device only.
func deviceAndHost(t *testing.T, b *broker, id string, dopts ...mqtt.Option) (d, h link.Link, ds *side) {
	t.Helper()
	e := openEnds(t, b, id, dopts, nil)
	return e.d, e.h, e.ds
}
