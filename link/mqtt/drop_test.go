package mqtt_test

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

var slow = link.Method{ID: 40, Channel: 3}

// TestCutLegLosesTheSession: the leg of the device is cut in the middle of a call.
// The device is down at once (TRANSPORT_DOWN, UNAVAILABLE for the open call), the
// host learns when the device returns, a new session opens, the handler ran once
// and no unit of the old connection is sent on the new one.
func TestCutLegLosesTheSession(t *testing.T) {
	b := startBroker(t)
	d, h, ds := deviceAndHost(t, b, "dev-001")
	var runs atomic.Int32
	started, release := make(chan struct{}, 4), make(chan struct{})
	stop, err := link.Serve(h, slow, func(ctx context.Context, q []byte) ([]byte, error) {
		runs.Add(1)
		started <- struct{}{}
		<-release
		return q, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	res := make(chan error, 1)
	go func() {
		_, err := link.Call[[]byte, []byte](bg, d, slow, []byte("old"))
		res <- err
	}()
	<-started
	before := sessions(d)
	ds.px.Cut()
	if err := <-res; !unavailable(err) {
		t.Fatalf("the open call ended with %v, want UNAVAILABLE", err)
	}
	eventually(t, "a new session of both ends", func() bool { return sessions(d) > before && sessions(h) >= 2 })
	if ds.ev.count(mqtt.EventDown, -1) < 1 || ds.stats.Ups.Load() < 2 {
		t.Fatalf("down events %d, connections up %d", ds.ev.count(mqtt.EventDown, -1), ds.stats.Ups.Load())
	}
	close(release)
	c, cancel := context.WithTimeout(bg, 5*time.Second)
	defer cancel()
	if got, err := link.Call[[]byte, []byte](c, d, slow, []byte("new")); err != nil || string(got) != "new" {
		t.Fatalf("a call of the new session: %q, %v", got, err)
	}
	if n := runs.Load(); n != 2 {
		t.Fatalf("the handler ran %d times for 2 calls", n)
	}
	// Nothing that was published on the first connection is published again on the second.
	ds.w.mu.Lock()
	defer ds.w.mu.Unlock()
	old := 0
	for _, p := range ds.w.Pubs {
		if bytes.Contains(p.Payload, []byte("old")) {
			old++
			if p.Conn > 1 {
				t.Fatalf("a unit of the first session was sent on connection %d: % X", p.Conn, p.Payload)
			}
		}
	}
	if old == 0 {
		t.Fatal("the request of the old call was never seen on the wire")
	}
}

// TestBrokerKilledAndStarted: the broker process dies and a new one starts on the
// same address; both ends reconnect, subscribe again and open a new session.
func TestBrokerKilledAndStarted(t *testing.T) {
	b := startBroker(t)
	d, h, ds := deviceAndHost(t, b, "dev-001")
	before := sessions(d)
	b.Restart()
	eventually(t, "a new session after the restart", func() bool { return sessions(d) > before && sessions(h) >= 2 })
	if ds.ev.count(mqtt.EventDown, -1) < 1 || ds.stats.Ups.Load() < 2 {
		t.Fatalf("down events %d, connections up %d", ds.ev.count(mqtt.EventDown, -1), ds.stats.Ups.Load())
	}
	c, cancel := context.WithTimeout(bg, 5*time.Second)
	defer cancel()
	stop, _ := link.Serve(h, slow, func(ctx context.Context, q []byte) ([]byte, error) { return q, nil })
	defer stop()
	if _, err := link.Call[[]byte, []byte](c, d, slow, []byte("x")); err != nil {
		t.Fatal(err)
	}
}

// TestTakeoverEndsTheConnectionForGood: a second client with the identifier of the
// device takes the connection over; the first gets reason code 0x8E and does not
// reconnect (spec.md 4.7).
func TestTakeoverEndsTheConnectionForGood(t *testing.T) {
	b := startBroker(t)
	d, _, ds := deviceAndHost(t, b, "dev-001")
	second, err := mqtt.Connect(bg, cfg(), fast(b, mqtt.WithDeviceID("dev-001"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	eventually(t, "the takeover", func() bool { return ds.ev.count(mqtt.EventTakenOver, 0x8E) == 1 })
	ups := ds.stats.Ups.Load()
	time.Sleep(1500 * time.Millisecond) // many attempts of 50..400 ms would show
	if ds.stats.Ups.Load() != ups || ds.stats.Refused.Load() != 0 || len(ds.w.Connects) != 1 {
		t.Fatalf("the taken over end connected again: %d connects through its relay", len(ds.w.Connects))
	}
	c, cancel := context.WithTimeout(bg, time.Second)
	defer cancel()
	if _, err := link.Call[[]byte, []byte](c, d, slow, nil); err == nil {
		t.Fatal("a call succeeded on a link that is down for good")
	}
}
