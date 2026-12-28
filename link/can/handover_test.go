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

// The hand-over is H complete units, 4 by default for this binding, which hands over by a channel (spec.md 4.8): with
// Link taking none, the unit after H is dropped and counted CAN_RX_FULL, and a first frame that finds H waiting is
// answered OVFLW, so that the sender's transfer ends (CAN_FC_ABORT); when Link has taken the units, the next one is received.
func TestHandOverDefaultIsFour(t *testing.T) { fillsAt(t, 4) }

// The same with H of 1 set explicitly, the default of a binding in which Link takes each unit at once.
func TestHandOverOfOneHoldsOneUnit(t *testing.T) { fillsAt(t, 1, can.WithHandOver(1)) }

func fillsAt(t *testing.T, h int, opts ...can.Option) {
	r := newVRig(t)
	a, b := r.pair(opts...)
	b.keep = true
	r.run(5)
	for i := 0; i < h; i++ {
		a.offer(t, 5, byte(i))
		r.run(5)
	}
	a.offer(t, 5, byte(h)) // an SF that finds H units waiting: dropped
	r.run(5)
	if c := b.d.Counters(); c.RxFull != 1 || len(b.units) != 0 {
		t.Fatalf("an SF with %d waiting: counters %+v, %d units", h, c, len(b.units))
	}
	a.offer(t, 30, byte(h+1)) // an FF that finds H waiting: FC OVFLW
	r.run(50)
	if c := a.d.Counters(); c.FCAbort != 1 || !a.d.Idle() || b.d.Counters().RxFull != 2 {
		t.Fatalf("an FF with %d waiting: counters %+v %+v", h, c, b.d.Counters())
	}
	if n := b.held(); n != h || len(b.units[0]) != 5 {
		t.Fatalf("%d units were held (want %d), the first of %d bytes", n, h, len(b.units[0]))
	}
	want := a.offer(t, 30, byte(h+2))
	r.run(50)
	if b.held() != 1 || !bytes.Equal(b.units[h], want) || b.d.Counters().RxFull != 2 {
		t.Errorf("after Link took the units: %d units, counters %+v", len(b.units), b.d.Counters())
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
// both ends fill with units of 100 bytes for 2 s of bus time loses none at H of 1 (the numbers in
// docs/design-can.md come from the Go transport, whose hand-over is a channel to another goroutine, and
// are why its default is 4).
func TestHandOverOfOneIsEnoughWhenLinkTakesAtOnce(t *testing.T) {
	r := newVRig(t)
	a, b := r.pair(can.WithHandOver(1))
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
