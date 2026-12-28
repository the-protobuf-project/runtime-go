package can_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can"
)

// counting is a port that counts the writes that were refused for room.
type counting struct {
	can.Port
	full int
}

func (c *counting) Write(f can.Frame, tag uint32) error {
	err := c.Port.Write(f, tag)
	if errors.Is(err, can.ErrQueueFull) {
		c.full++
	}
	return err
}

// addCounting puts a node on the bus with a driver that goes through a counting port.
func (r *vrig) addCounting(opts ...can.Option) (*vnode, *counting) {
	n := r.bus.Node()
	c := &counting{Port: n}
	d, err := can.NewDriver(c, append([]can.Option{can.WithClock(r.clock)}, opts...)...)
	if err != nil {
		r.t.Fatal(err)
	}
	v := &vnode{d: d, n: n}
	r.nodes = append(r.nodes, v)
	return v, c
}

// The room of the transmit queue is taken by a frame of another identifier that does not leave (a node alone gets
// no ACK): the writes are refused for 20 ms and offered again; when a second node joins, the frame leaves, the
// engine's frame goes after it and the unit crosses; no counter moves, N_As having run from the first offer.
func TestQueueFullForAWhileOnTheBusIsNotAFailure(t *testing.T) {
	r := newVRig(t)
	a, port := r.addCounting(can.WithIDs(0x100, 0x101))
	a.n.SetTxQueue(1)
	r.run(5)
	if err := a.n.Write(can.Frame{ID: 0x7FF, Data: []byte{1}}, 1000); err != nil {
		t.Fatal(err)
	}
	u := a.offer(t, 100, 5)
	r.run(20)
	if port.full < 20 || a.d.Idle() {
		t.Fatalf("%d refusals in 20 ms, idle %t", port.full, a.d.Idle())
	}
	b := r.add(can.WithIDs(0x101, 0x100))
	r.run(200)
	if len(b.units) != 1 || !bytes.Equal(b.units[0], u) {
		t.Fatalf("%d units", len(b.units))
	}
	if c := a.d.Counters(); c.NAs+c.NBs != 0 || b.d.Counters().NCr != 0 || !a.d.Idle() {
		t.Errorf("counters %+v %+v", c, b.d.Counters())
	}
}

// A queue that stays full (a node alone gets no ACK, so the frame of another identifier never leaves) ends the
// transfer by N_As, one second after the first offer.
func TestQueueThatStaysFullEndsByNAsOnTheBus(t *testing.T) {
	r := newVRig(t)
	a, port := r.addCounting(can.WithIDs(0x100, 0x101))
	a.n.SetTxQueue(1)
	r.run(5)
	if err := a.n.Write(can.Frame{ID: 0x7FF, Data: []byte{1}}, 1000); err != nil {
		t.Fatal(err)
	}
	a.offer(t, 100, 5)
	r.run(990)
	if c := a.d.Counters(); c.NAs != 0 || a.d.Idle() || port.full < 900 {
		t.Fatalf("at 990 ms: counters %+v, %d refusals", c, port.full)
	}
	r.run(20)
	if c := a.d.Counters(); c.NAs != 1 || !a.d.Idle() {
		t.Errorf("at 1010 ms: counters %+v", c)
	}
}

// A port that loses a format after the start (a classic controller under an FD link) refuses with UNSUPPORTED: the
// transfer ends at once and CAN_N_AS counts it.
func TestUnsupportedFormatOnTheBusEndsAtOnce(t *testing.T) {
	r := newVRig(t)
	a, b := r.pair(can.WithFD(true))
	r.run(5)
	a.n.SetCaps(can.CapFIFO)
	a.offer(t, 100, 5)
	r.run(10)
	if c := a.d.Counters(); c.NAs != 1 || !a.d.Idle() || len(b.units) != 0 || len(r.bus.Frames()) != 0 {
		t.Errorf("counters %+v, %d frames on the bus", c, len(r.bus.Frames()))
	}
}
