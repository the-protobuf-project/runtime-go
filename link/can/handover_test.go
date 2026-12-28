package can_test

import (
	"bytes"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can"
)

// held takes every unit that waits for Link and says how many there were.
func (v *vnode) held() (n int) {
	for v.take() {
		n++
	}
	return n
}

// The hand-over is H complete units, 1 by default (spec.md 4.8): with Link taking none, a second unit is dropped
// and counted CAN_RX_FULL, and a first frame that finds one waiting is answered OVFLW, so that the sender's
// transfer ends (CAN_FC_ABORT); when Link has taken the unit, the next one is received.
func TestHandOverDefaultIsOne(t *testing.T) {
	r := newVRig(t)
	a, b := r.pair()
	b.keep = true
	r.run(5)
	a.offer(t, 5, 1) // an SF
	r.run(5)
	a.offer(t, 5, 2) // an SF that finds the unit still waiting: dropped
	r.run(5)
	if c := b.d.Counters(); c.RxFull != 1 || len(b.units) != 0 {
		t.Fatalf("a second SF with one waiting: counters %+v, %d units", c, len(b.units))
	}
	a.offer(t, 30, 3) // an FF that finds it waiting: FC OVFLW
	r.run(50)
	if c := a.d.Counters(); c.FCAbort != 1 || !a.d.Idle() || b.d.Counters().RxFull != 2 {
		t.Fatalf("an FF with one waiting: counters %+v %+v", c, b.d.Counters())
	}
	if n := b.held(); n != 1 || len(b.units[0]) != 5 {
		t.Fatalf("%d units were held, the first of %d bytes", n, len(b.units[0]))
	}
	want := a.offer(t, 30, 4)
	r.run(50)
	if b.held() != 1 || !bytes.Equal(b.units[1], want) || b.d.Counters().RxFull != 2 {
		t.Errorf("after Link took the unit: %d units, counters %+v", len(b.units), b.d.Counters())
	}
}

// H of 2, 3 and 64 hold that many units for Link and drop the next one (CAN_RX_FULL).
func TestHandOverHoldsHUnits(t *testing.T) {
	for _, h := range []int{2, 3, 64} {
		r := newVRig(t)
		a, b := r.pair(can.WithHandOver(h))
		b.keep = true
		r.run(5)
		for i := 0; i <= h; i++ {
			a.offer(t, 5, byte(i))
			r.run(3)
		}
		if c := b.d.Counters(); c.RxFull != 1 {
			t.Errorf("H %d: %d units offered, CAN_RX_FULL %d, expected 1", h, h+1, c.RxFull)
		}
		if n := b.held(); n != h {
			t.Errorf("H %d: %d units held", h, n)
		}
		for i, u := range b.units {
			if u[0] != byte(i) {
				t.Errorf("H %d: unit %d is the offered unit %d: the order is lost", h, i, u[0])
			}
		}
	}
}

// With Link taking each unit at once, as the call into the receive entry point does in the C driver, a link that
// both ends fill with units of 100 bytes for 2 s of bus time loses none at H of 1 (the numbers of g-01 come
// from the Go transport, whose hand-over is a channel to another goroutine).
func TestHandOverOfOneIsEnoughWhenLinkTakesAtOnce(t *testing.T) {
	r := newVRig(t)
	a, b := r.pair()
	r.run(5)
	for ms := 0; ms < 2000; ms++ {
		for _, v := range []*vnode{a, b} {
			if v.d.Idle() {
				v.offer(t, 100, byte(ms))
			}
		}
		r.run(1)
	}
	if len(a.units) < 200 || len(b.units) < 200 {
		t.Errorf("only %d and %d units crossed", len(a.units), len(b.units))
	}
	for _, v := range []*vnode{a, b} {
		if c := v.d.Counters(); c.RxFull+c.FCAbort+c.NBs+c.NCr != 0 {
			t.Errorf("counters %+v", c)
		}
	}
}
