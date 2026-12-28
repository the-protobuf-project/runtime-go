package drivers

import (
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
)

func TestMemoryPairOpensAndCountsWhatItSends(t *testing.T) {
	cfg := link.NewConfig(link.WithMaxPacket(244))
	h, d, err := OpenMemory(244, cfg, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := WaitOpen(ctx, h); err != nil {
		t.Fatal(err)
	}
	s := Add(h.Snap(), d.Snap())
	if !s.TxKnown || !s.UnitsKnown || s.TxUnits < 4 || s.TxBytes < 4*20 {
		t.Errorf("after the handshake: %+v (HELLO and SETUP are at least two units each way)", s)
	}
	if h.Snap().SessionsLost != 0 || h.Snap().Retransmits != 0 {
		t.Errorf("a clean wire lost something: %+v", h.Snap())
	}
}

func TestSnapshotsAddAndKnowOnlyWhatBothKnow(t *testing.T) {
	a := runner.Snapshot{Retransmits: 1, TxBytes: 10, TxUnits: 2, TxKnown: true, UnitsKnown: true}
	b := runner.Snapshot{Retransmits: 2, TxBytes: 5, TxUnits: 1, UnitsKnown: true}
	got := Add(a, b)
	if got.Retransmits != 3 || got.TxBytes != 15 || got.TxUnits != 3 || got.TxKnown || !got.UnitsKnown {
		t.Errorf("Add = %+v", got)
	}
}

func TestUDPPairOpens(t *testing.T) {
	cfg := link.NewConfig(link.WithMaxPacket(1400))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	d, err := UDP("127.0.0.1:0", "127.0.0.1:1", 1400)(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	d.Close()
	if _, err := UDP("127.0.0.1:0", "127.0.0.1:1", 10)(ctx, cfg); err == nil {
		t.Error("a unit of 10 bytes was accepted")
	}
}

func TestPtyGivesASlavePath(t *testing.T) {
	p, err := OpenPty()
	if err != nil {
		t.Skipf("no pty here: %v", err)
	}
	defer p.Close()
	if len(p.Path) < 6 || p.Path[:5] != "/dev/" || p.Master == nil {
		t.Errorf("path %q", p.Path)
	}
}
