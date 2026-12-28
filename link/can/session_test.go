package can_test

import (
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can"
	"github.com/the-protobuf-project/runtime-go/link/can/sim"
)

// noFault checks that no counter that stands for a fault of the engine went up on a clean bus.
func noFault(t *testing.T, name string, s *can.Stats) {
	t.Helper()
	if c := s.Load(); c.BadFrame+c.Seq+c.NAs+c.NBs+c.NAr+c.NCr != 0 {
		t.Errorf("%s: counters on a clean bus: %+v", name, c)
	}
}

func TestSessionOverClassicFrames(t *testing.T) {
	e := open(t, sim.NewBus(500000, sim.WithImmediate()), cfg(), roomy)
	soakRun(t, e.a, e.b)
	noFault(t, "a", e.sa)
	noFault(t, "b", e.sb)
}

func TestSessionOverExtendedIdentifiers(t *testing.T) {
	e := open(t, sim.NewBus(500000, sim.WithImmediate()), cfg(), can.WithExtended(), can.WithUnitSize(100), roomy)
	soakRun(t, e.a, e.b)
}

func TestSessionOverCANFD(t *testing.T) {
	e := open(t, sim.NewBus(500000, sim.WithImmediate()), cfg(), can.WithFD(true), roomy)
	soakRun(t, e.a, e.b)
	noFault(t, "a", e.sa)
}
