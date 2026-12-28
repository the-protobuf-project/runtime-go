package can_test

import (
	"bytes"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can/isotp"
)

// The silent peer at each stage (api.md 7.4): the frame that is lost, the counter that says so, nothing
// delivered, the engine idle again, and the next unit crossing.
func TestALostFrameEndsTheUnitByTheTimerOrTheSequenceNumber(t *testing.T) {
	for _, c := range []struct {
		name   string
		node   int // the node whose frame is lost: 0 sends the unit, 1 answers with the FC
		nth    int
		check  func(a, b isotp.Counters) bool
		waitMs int
	}{
		{"the FF", 0, 1, func(a, b isotp.Counters) bool { return a.NBs == 1 }, 1100},
		{"the FC", 1, 1, func(a, b isotp.Counters) bool { return a.NBs == 1 }, 1100},
		{"the first CF", 0, 2, func(a, b isotp.Counters) bool { return b.Seq == 1 }, 100},
		{"a CF in the middle", 0, 10, func(a, b isotp.Counters) bool { return b.Seq == 1 }, 100},
		{"the last CF", 0, 35, func(a, b isotp.Counters) bool { return b.NCr == 1 }, 1100},
	} {
		r := newVRig(t)
		a, b := r.pair()
		r.run(5)
		r.bus.LoseNth(c.node, c.nth)
		a.offer(t, 244, 1)
		r.run(c.waitMs)
		if len(b.units) != 0 || !a.d.Idle() || !c.check(a.d.Counters(), b.d.Counters()) {
			t.Errorf("%s: units %d, idle %t, counters %+v %+v", c.name, len(b.units), a.d.Idle(), a.d.Counters(), b.d.Counters())
		}
		u := a.offer(t, 244, 2)
		r.run(100)
		if len(b.units) != 1 || !bytes.Equal(b.units[0], u) {
			t.Errorf("%s: the next unit did not cross", c.name)
		}
	}
}

// A dropped FC ends by N_Bs at one second to the millisecond, and not before.
func TestNBsIsOneSecond(t *testing.T) {
	r := newVRig(t)
	a, _ := r.pair()
	r.run(5)
	r.bus.LoseNth(1, 1)
	a.offer(t, 100, 1)
	r.run(990)
	if a.d.Counters().NBs != 0 || a.d.Idle() {
		t.Fatal("N_Bs ran out early")
	}
	r.run(30)
	if a.d.Counters().NBs != 1 || !a.d.Idle() {
		t.Fatalf("N_Bs did not run out: %+v", a.d.Counters())
	}
}

// A unit sent again while the receiver still waits for a CF of the failed one: the first frame
// restarts the reception, and the unit arrives once (the rule where Zephyr's engine fails).
func TestAnSFOrFFOfTheRetransmissionWins(t *testing.T) {
	for _, n := range []int{5, 100} { // an SF, and an FF
		r := newVRig(t)
		a, b := r.pair()
		r.run(5)
		r.bus.LoseNth(0, 35)
		a.offer(t, 244, 1)
		r.run(100)
		if b.d.Counters().Seq != 0 || len(b.units) != 0 {
			t.Fatal("the failed unit was not left waiting")
		}
		u := a.offer(t, n, 9)
		r.run(200)
		c := b.d.Counters()
		if len(b.units) != 1 || !bytes.Equal(b.units[0], u) || c.Unexpected != 1 || c.NCr != 0 {
			t.Errorf("unit of %d bytes: %d units, counters %+v", n, len(b.units), c)
		}
	}
}
