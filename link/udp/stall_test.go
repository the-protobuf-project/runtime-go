package udp

import (
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/stall"
)

// TestStallRun is the measurement of link#22 over UDP on 127.0.0.1: calls in a row
// while the other end publishes an acknowledged reading (set STALL_CALLS).
func TestStallRun(t *testing.T) {
	if stall.Env("STALL_CALLS", 0) == 0 {
		t.Skip("STALL_CALLS is not set")
	}
	ca, cb := connectedPair(t)
	cfg := stall.Config(400 * time.Millisecond)
	d, err := Use(ca, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	h, err := Use(cb, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	ctx, cancel := context.WithTimeout(bg, 10*time.Minute)
	defer cancel()
	for _, l := range []link.Link{d, h} {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatal(err)
		}
	}
	stall.Each(t, ctx, "go-host/go-device/udp", h, d)
}
