package mqtt_test

import (
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/soak"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

var bg = context.Background()

// cfg is the link configuration of the tests: the ack timeout is above the time of four legs.
func cfg() link.Config {
	c := soak.Config()
	link.WithTimeouts(150*time.Millisecond, 0, 0)(&c)
	return c
}

// fast gives the options of a test: the broker, the shortest waits.
func fast(b *broker, extra ...mqtt.Option) []mqtt.Option {
	return append([]mqtt.Option{mqtt.WithBroker(b.URL()), mqtt.WithReconnect(50*time.Millisecond, 400*time.Millisecond)}, extra...)
}

// pairOver connects a device and a host over the broker and waits for the session.
func pairOver(t *testing.T, b *broker, id string, dev, host []mqtt.Option) (d, h link.Link, hs *mqtt.Host) {
	t.Helper()
	hs, err := mqtt.Listen(bg, cfg(), append(fast(b), host...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hs.Close() })
	d, err = mqtt.Connect(bg, cfg(), append(fast(b, mqtt.WithDeviceID(id)), dev...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	ctx, cancel := context.WithTimeout(bg, 20*time.Second)
	defer cancel()
	h, got, err := hs.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	if got != id {
		t.Fatalf("the host heard %q, not %q", got, id)
	}
	for _, l := range []link.Link{d, h} {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatalf("the session did not open: %v", err)
		}
	}
	return d, h, hs
}

// TestSessionOverTheBroker: a device and a host open a session through a real
// broker, and a publish, calls and the three stream shapes run both ways.
func TestSessionOverTheBroker(t *testing.T) {
	b := startBroker(t)
	d, h, _ := pairOver(t, b, "dev-001", nil, nil)
	ctx, cancel := context.WithTimeout(bg, 90*time.Second)
	defer cancel()
	s := soak.Run(ctx, t, d, h, soak.Small())
	t.Logf("soak over mqtt: %s", s)
}
