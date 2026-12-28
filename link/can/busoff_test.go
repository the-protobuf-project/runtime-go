package can_test

import (
	"bytes"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can"
	"github.com/the-protobuf-project/runtime-go/link/can/sim"
)

// Bus-off is transport down at once; a port that does not recover by itself is asked after 1 s, and the wait
// doubles at each bus-off that follows with no frame of the peer between, up to 60 s (spec.md 4.8).
func TestBusOffBackoffDoublesToSixtySeconds(t *testing.T) {
	r := newVRig(t)
	a, b := r.pair()
	r.run(5)
	want := []uint64{1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000}
	for i, w := range want {
		before := len(a.notes)
		a.n.BusOff()
		r.run(1)
		if a.d.Up() || len(a.downs) != i+1 {
			t.Fatalf("bus-off %d: the transport is still up (downs %d)", i+1, len(a.downs))
		}
		down := r.clock.Now()
		r.run(int(w) + 200)
		var asked uint64
		for j := before; j < len(a.notes); j++ {
			if a.notes[j].Kind == can.NoteRecover {
				asked = a.at[j]
			}
		}
		if asked == 0 || asked-down < w || asked-down > w+3 {
			t.Fatalf("bus-off %d: asked to recover after %d ms, expected %d", i+1, asked-down, w)
		}
		if !a.d.Up() || len(a.ups) != i+2 {
			t.Fatalf("bus-off %d: no new transport up after the recovery (ups %d)", i+1, len(a.ups))
		}
	}
	if c := a.d.Counters(); c.BusOff != uint64(len(want)) {
		t.Errorf("CAN_BUS_OFF %d", c.BusOff)
	}
	// a frame of the peer between two bus-offs starts the wait again at 1 s
	b.offer(t, 5, 1)
	r.run(50)
	a.n.BusOff()
	r.run(1)
	down := r.clock.Now()
	r.run(1300)
	if a.at[len(a.at)-1]-down > 1010 || a.count(can.NoteRecover) != len(want)+1 {
		t.Errorf("after a frame of the peer the wait is not 1 s again: %v", a.at[len(a.at)-3:])
	}
}

// A port with CapAutoRecover is not asked: the binding does not hold it back.
func TestAPortThatRecoversByItselfIsNotAsked(t *testing.T) {
	r := newVRig(t)
	a, _ := r.pair()
	a.n.SetAutoRecover(1_408 * 2)
	r.run(5)
	a.n.BusOff()
	r.run(50)
	if !a.d.Up() || a.count(can.NoteRecover) != 0 || len(a.ups) != 2 {
		t.Errorf("up %t, asked %d, ups %v", a.d.Up(), a.count(can.NoteRecover), a.ups)
	}
}

// A node alone on the bus gets no ACK: error passive for ever, never bus-off, every frame ends by N_As; a second
// node that joins gets the unit across.
func TestANodeAloneIsErrorPassiveAndEveryFrameEndsByNAs(t *testing.T) {
	r := newVRig(t)
	a := r.add(can.WithIDs(0x100, 0x101))
	r.run(5)
	a.offer(t, 5, 1)
	r.run(1100)
	if c := a.d.Counters(); c.NAs != 1 || c.Passive != 1 || c.BusOff != 0 || a.n.State() != can.ErrorPassive || !a.d.Idle() {
		t.Errorf("alone: counters %+v, state %v", c, a.n.State())
	}
	b := r.add(can.WithIDs(0x101, 0x100))
	r.run(5)
	u := a.offer(t, 5, 2)
	r.run(100)
	// the frame that was on the bus when N_As ran out cannot be dropped by an abort (4.8 says so): it goes out
	// when the second node comes, and the CRC trailer of Link, with the nonces of the session, is what makes it harmless
	if n := len(b.units); n != 2 || !bytes.Equal(b.units[1], u) {
		t.Errorf("the second node got %d units, the last is the new one: %t", n, n > 0 && bytes.Equal(b.units[n-1], u))
	}
}

// Two nodes that send one identifier at once, with different data, give bit errors at both and, if it goes
// on, bus-off at both: a fault of the deployment that the counters show.
func TestOneIdentifierSentByTwoNodesEndsInBusOff(t *testing.T) {
	bus := sim.NewBus(500000)
	x, y, z := bus.Node(), bus.Node(), bus.Node() // z hears and acknowledges
	for _, n := range []*sim.Node{x, y} {
		if err := n.Write(can.Frame{ID: 0x123, Data: []byte{byte(n.Index())}}, 1); err != nil {
			t.Fatal(err)
		}
	}
	for ms := uint64(1); ms < 30; ms++ {
		bus.Run(ms)
	}
	if x.State() != can.BusOff || y.State() != can.BusOff || z.State() != can.ErrorActive {
		t.Errorf("states %v %v %v", x.State(), y.State(), z.State())
	}
}
