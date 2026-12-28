package memory_test

import (
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/stall"
	"github.com/the-protobuf-project/runtime-go/link/memory"
)

// TestStallRun is the measurement of link#22 over a wire in memory: calls in a row
// while the other end publishes an acknowledged reading (set STALL_CALLS).
func TestStallRun(t *testing.T) {
	if stall.Env("STALL_CALLS", 0) == 0 {
		t.Skip("STALL_CALLS is not set")
	}
	w := memory.NewWire()
	cfg := stall.Config(400 * time.Millisecond)
	d, err := memory.Connect(bg, w.A(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	h, err := memory.Connect(bg, w.B(), cfg)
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
	stall.Each(t, ctx, "go-host/go-device/memory", h, d)
}
