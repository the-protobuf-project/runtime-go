package mqtt_test

import (
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/stall"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

// pairWith connects a device and a host over the broker with one configuration for both.
func pairWith(t *testing.T, b *broker, id string, c link.Config) (d, h link.Link) {
	t.Helper()
	hs, err := mqtt.Listen(bg, c, fast(b)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hs.Close() })
	if d, err = mqtt.Connect(bg, c, fast(b, mqtt.WithDeviceID(id))...); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	ctx, cancel := context.WithTimeout(bg, 20*time.Second)
	defer cancel()
	if h, _, err = hs.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	for _, l := range []link.Link{d, h} {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return d, h
}

// TestCallsNeedNoTimer: calls in a row cross the acknowledged readings of the device
// every 5 ms over the broker, and the ack timeout is 30 s, so that a call that waits
// for a retransmission, or for any timer, takes seconds. None takes 500 ms (link#22:
// a C++ device over this broker left about 1 call in 100 to the ack timeout).
func TestCallsNeedNoTimer(t *testing.T) {
	b := startBroker(t)
	d, h := pairWith(t, b, "dev-001", stall.Config(30*time.Second))
	r, err := stall.Run(bg, "go-host/go-device/mqtt", h, d, 3000, 5*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(r.String())
	if r.Max > 500*time.Millisecond {
		t.Fatalf("a call took %v: it waited for a timer", r.Max)
	}
}
