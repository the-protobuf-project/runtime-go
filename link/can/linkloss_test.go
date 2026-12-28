package can_test

import (
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/can"
	"github.com/the-protobuf-project/runtime-go/link/can/sim"
	"github.com/the-protobuf-project/runtime-go/link/core"
)

// 2 percent of the frames are lost: Link repairs it, each message arrives once.
func TestFrameLossIsRepairedByLink(t *testing.T) {
	bus := sim.NewBus(500000, sim.WithImmediate())
	e := open(t, bus, cfg())
	bus.LoseRate(20, 7)
	publishAll(t, e.a, e.b, 40, func(int) int { return 30 })
	if bus.Lost() == 0 {
		t.Error("no frame was lost: the test shows nothing")
	}
	t.Logf("40 messages, %d frames lost, retransmits %d, N_Cr %d N_Bs %d", bus.Lost(), e.a.Counters().Get(core.Retransmits), e.sb.Load().NCr, e.sa.Load().NBs)
}

// A flow control frame that is lost ends the transfer by N_Bs, one second later; the unit is lost, the
// transport stays up, and Link sends the message again.
func TestDroppedFlowControlEndsByNBsAndLinkRepairs(t *testing.T) {
	bus := sim.NewBus(500000, sim.WithImmediate())
	e := open(t, bus, cfg())
	bus.LoseNth(e.nb.Index(), 1) // the next frame of b is the FC of the unit that a is about to send
	start := time.Now()
	publishAll(t, e.a, e.b, 1, func(int) int { return 100 })
	if n := e.sa.Load().NBs; n != 1 {
		t.Errorf("N_Bs counted %d times, expected once", n)
	}
	if d := time.Since(start); d < time.Second {
		t.Errorf("the message arrived after %v, before N_Bs could run out", d)
	}
	if sessions(e.a) != 1 || sessions(e.b) != 1 {
		t.Errorf("the session was lost: %d %d", sessions(e.a), sessions(e.b))
	}
}

// lossy runs 2,000 acknowledged messages over a bus that loses 1 percent of the frames: each arrives once, in order.
func lossy(t *testing.T, name string, opts ...can.Option) {
	bus := sim.NewBus(500000, sim.WithImmediate())
	e := open(t, bus, cfg(), append([]can.Option{roomy}, opts...)...)
	bus.LoseRate(10, 99)
	start := time.Now()
	publishAll(t, e.a, e.b, 2000, func(i int) int { return 12 + i%20 })
	t.Logf("2000 acknowledged messages over a bus that loses 1 percent of the frames, %s: all arrived once and in order; %d frames lost, %d N_Bs, %d N_Cr, %s",
		name, bus.Lost(), e.sa.Load().NBs, e.sb.Load().NCr, time.Since(start).Round(time.Millisecond))
}

// With FD frames a message is one frame, so a loss costs the ack timeout and no flow control.
func TestTwoThousandMessagesOverALossyBusFD(t *testing.T) { lossy(t, "CAN FD", can.WithFD(true)) }

// With classic frames a message is a first frame, consecutive frames and an FC: the FC that is lost costs
// N_Bs, one second each, so this run takes about 40 seconds.
func TestTwoThousandMessagesOverALossyBusClassic(t *testing.T) {
	if testing.Short() {
		t.Skip("about 40 seconds: a lost FC ends by N_Bs, one second")
	}
	lossy(t, "classic")
}
