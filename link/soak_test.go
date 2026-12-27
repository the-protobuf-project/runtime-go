package link_test

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/internal/soak"
	"github.com/the-protobuf-project/runtime-go/link/memory"
)

// soakSeed is the seed of the harsh wire of the soak, unless LINK_SOAK_SEED
// names another; the fates of the units follow from it.
func soakSeed() uint64 {
	if v, err := strconv.ParseUint(os.Getenv("LINK_SOAK_SEED"), 10, 64); err == nil {
		return v
	}
	return 20261228
}

// TestSoakOverAHarshWire is milestone M4: 10,000 messages, acknowledged
// publishes, calls and stream items in both directions, over the harsh bad wire
// (10 per cent of drop, repeat, reorder, delay and corruption), each delivered
// exactly once and in order per channel, and not a goroutine left.
func TestSoakOverAHarshWire(t *testing.T) {
	if testing.Short() {
		t.Skip("the soak takes a minute")
	}
	seed := soakSeed()
	t.Logf("soak: seed=%d", seed)
	p := newPair(t, soak.HarshConfig(), memory.WithImpairment(memory.Harsh(seed)))
	c, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	s := soak.Run(c, t, p.a, p.b, soak.Standard())
	ab, ba := p.wire.Stats()
	t.Logf("soak: messages=%d seed=%d duration=%s retransmits=%d packets_out=%d sessions_lost=%d", s.Messages, seed,
		s.Duration.Round(time.Millisecond), s.Retransmits, s.PacketsOut, s.Lost)
	t.Logf("soak wire: %+v / %+v", ab, ba)
	if s.Messages != 10000 || s.Lost != 0 {
		t.Fatalf("messages %d, sessions lost %d", s.Messages, s.Lost)
	}
}

func TestSoakSmallOverAMildWire(t *testing.T) {
	p := newPair(t, soak.Config(), memory.WithImpairment(memory.Mild(soakSeed())))
	c, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	s := soak.Run(c, t, p.a, p.b, soak.Small())
	t.Logf("soak small: %s", s)
}
