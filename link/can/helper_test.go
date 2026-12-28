package can_test

import (
	"context"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can"
	"github.com/the-protobuf-project/runtime-go/link/can/sim"
	"github.com/the-protobuf-project/runtime-go/link/internal/soak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

var bg = context.Background()

// roomy is the hand-over of the tests that run the soak workload over a bus of immediate mode: both ends send
// all the time, and Link takes a unit from the channel of the transport on its own goroutine, so with the
// default of 1 (spec.md 4.8, H) the next first frame of the peer often arrives while the last unit still waits
// and is answered OVFLW (see the note g-01 of the lead folder: 589 CAN_RX_FULL for 600 messages, ten times the time).
// These tests are about the session and not about that rule, so they ask for 4.
var roomy = can.WithHandOver(4)

// cfg is the link configuration of the tests: the soak one, with an ack timeout that suits a bus with no time.
func cfg(opts ...link.Option) link.Config {
	c := soak.Config()
	link.WithTimeouts(40*time.Millisecond, 0, 0)(&c)
	for _, o := range opts {
		o(&c)
	}
	return c
}

// ends are two links over a bus of immediate mode, with the counters of each.
type ends struct {
	a, b   link.Link
	sa, sb *can.Stats
	na, nb *sim.Node
}

// open makes two nodes on the bus with the identifiers 0x100 and 0x101 (or the options given), uses
// them for two links and waits for the session. extra are the options of both ends.
func open(t testing.TB, bus *sim.Bus, c link.Config, extra ...can.Option) *ends {
	t.Helper()
	return openAt(t, bus, c, 0x100, 0x101, extra...)
}

// openAt is open with the identifiers a sends on (tx) and receives on (rx); b has them the other way round.
func openAt(t testing.TB, bus *sim.Bus, c link.Config, tx, rx uint32, extra ...can.Option) *ends {
	t.Helper()
	e := &ends{sa: &can.Stats{}, sb: &can.Stats{}, na: bus.Node(), nb: bus.Node()}
	var err error
	if e.a, err = can.Use(e.na, c, append([]can.Option{can.WithIDs(tx, rx), can.WithStats(e.sa)}, extra...)...); err != nil {
		t.Fatal(err)
	}
	if e.b, err = can.Use(e.nb, c, append([]can.Option{can.WithIDs(rx, tx), can.WithStats(e.sb)}, extra...)...); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.a.Close(); _ = e.b.Close() })
	ctx, cancel := context.WithTimeout(bg, 20*time.Second)
	defer cancel()
	for _, l := range []link.Link{e.a, e.b} {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatalf("the session did not open: %v", err)
		}
	}
	return e
}

// soakRun runs the soak workload between two open links: publishes, calls and the three stream shapes.
func soakRun(t testing.TB, a, b link.Link) {
	t.Helper()
	ctx, cancel := context.WithTimeout(bg, 120*time.Second)
	defer cancel()
	t.Logf("soak: %s", soak.Run(ctx, t, a, b, soak.Small()))
}
