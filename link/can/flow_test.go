package can_test

import (
	"bytes"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can"
)

// A receiver announces STmin 5 ms and BS 4: the gaps between the CFs on the bus are at least 5 ms (also
// across a block) and the FC comes first after the FF and then after every 4 CFs.
func TestStminAndBlockSizeAreTheReceiversChoice(t *testing.T) {
	r := newVRig(t)
	a := r.add(can.WithIDs(0x100, 0x101))
	b := r.add(can.WithIDs(0x101, 0x100), can.WithBlockSize(4), can.WithSTmin(5))
	r.run(5)
	u := a.offer(t, 200, 3)
	r.run(1000)
	if len(b.units) != 1 || !bytes.Equal(b.units[0], u) {
		t.Fatal("the unit did not cross")
	}
	var cfs, fcs int
	last := uint64(0)
	for _, l := range r.bus.Frames() {
		switch {
		case l.From == 1:
			fcs++
		case l.Frame.Data[0]>>4 == 2:
			if cfs > 0 && l.AtUs/1000-last/1000 < 5 { // the clock counts milliseconds
				t.Errorf("CF %d follows the last one after %d ms, STmin is 5 ms", cfs+1, l.AtUs/1000-last/1000)
			}
			cfs++
			last = l.AtUs
		}
	}
	if want := 1 + (cfs-1)/4; fcs != want {
		t.Errorf("%d CFs and %d FCs, expected %d", cfs, fcs, want)
	}
	if c := a.d.Counters(); c.NBs+c.NAs != 0 {
		t.Errorf("sender counters %+v", c)
	}
}

// A receive queue of 4 frames, STmin 0 and BS 0, a unit of 244 bytes: the queue overruns and the unit is
// lost; with BS 3 and STmin 1 ms it passes (api.md 7.4).
func TestReceiveQueueOverrun(t *testing.T) {
	r := newVRig(t)
	a, b := r.pair()
	b.n.SetRxQueue(4, 20) // the application looks at the port every 20 ms
	r.run(25)
	a.offer(t, 244, 6)
	r.run(500)
	if len(b.units) != 0 || b.d.Counters().RxOverrun == 0 || b.count(can.NoteOverrun) == 0 {
		t.Errorf("no overrun: %d units, counters %+v", len(b.units), b.d.Counters())
	}

	r = newVRig(t)
	c, d := r.add(can.WithIDs(0x100, 0x101)), r.add(can.WithIDs(0x101, 0x100), can.WithBlockSize(3), can.WithSTmin(1))
	d.n.SetRxQueue(4, 20)
	r.run(25)
	want := c.offer(t, 244, 6)
	r.run(3000)
	if len(d.units) != 1 || !bytes.Equal(d.units[0], want) || d.d.Counters().RxOverrun != 0 {
		t.Errorf("BS 3 and STmin 1: %d units, counters %+v", len(d.units), d.d.Counters())
	}
}

// A receiver with no room for a unit answers an FF with OVFLW and the sender aborts (CAN_FC_ABORT).
func TestNoRoomIsAnOverflow(t *testing.T) {
	r := newVRig(t)
	a, b := r.pair(can.WithHandOver(1))
	r.run(5)
	b.d.Pass(r.clock.Now()) // b takes nothing: its notices stay where they are
	for i := 0; i < 2; i++ {
		a.offer(t, 30, byte(i))
		r.run(50)
	}
	if len(b.units) != 2 {
		t.Fatalf("with room for one unit and a reader that takes it at once, %d units", len(b.units))
	}
	r2 := newVRig(t)
	c, d := r2.pair(can.WithMaxPacket(40))
	r2.run(5)
	c.offer(t, 200, 1) // above the receiver's max_packet + 4: FC OVFLW and nothing stored
	r2.run(100)
	if len(d.units) != 0 || d.d.Counters().RxFull != 1 || c.d.Counters().FCAbort != 1 || !c.d.Idle() {
		t.Errorf("oversize: %d units, counters %+v %+v", len(d.units), c.d.Counters(), d.d.Counters())
	}
}
