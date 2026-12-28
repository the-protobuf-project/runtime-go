package can_test

import (
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can"
	"github.com/the-protobuf-project/runtime-go/link/can/sim"
)

// vnode is a driver on a node of the bus, with what it told Link.
type vnode struct {
	d     *can.Driver
	n     *sim.Node
	units [][]byte
	ups   []uint64 // the times of the Up notices
	downs []uint64
	notes []can.Note
	at    []uint64 // the times of the notes
	now   uint64
	keep  bool // Link does not take units: they wait in the driver until take
}

// take lets Link take the unit at the head of the hand-over, as the transport does when its channel is read.
func (v *vnode) take() bool {
	n, ok := v.d.Peek()
	if !ok || n.Kind != can.NoticeUnit {
		return false
	}
	v.units = append(v.units, n.Unit)
	v.d.Pop()
	return true
}

// Pass runs the driver and takes what it has for Link, as the transport does.
func (v *vnode) Pass(now uint64) {
	v.now = now
	v.d.Pass(now)
	for _, n := range v.d.Notes() {
		v.notes, v.at = append(v.notes, n), append(v.at, now)
	}
	for {
		n, ok := v.d.Peek()
		if !ok || (v.keep && n.Kind == can.NoticeUnit) {
			return
		}
		switch n.Kind {
		case can.NoticeUp:
			v.ups = append(v.ups, now)
		case can.NoticeDown:
			v.downs = append(v.downs, now)
		case can.NoticeUnit:
			v.units = append(v.units, n.Unit)
		}
		v.d.Pop()
	}
}

// count is how many notes of the kind there were.
func (v *vnode) count(k can.NoteKind) (n int) {
	for _, x := range v.notes {
		if x.Kind == k {
			n++
		}
	}
	return n
}

// vrig is a bus and a manual clock; the tests step both.
type vrig struct {
	t     *testing.T
	clock *sim.Clock
	bus   *sim.Bus
	nodes []*vnode
}

func newVRig(t *testing.T, opts ...sim.BusOption) *vrig {
	return &vrig{t: t, clock: sim.NewClock(), bus: sim.NewBus(500000, append([]sim.BusOption{sim.WithRecording()}, opts...)...)}
}

// add puts a node on the bus; its driver has the options and the clock of the rig.
func (r *vrig) add(opts ...can.Option) *vnode {
	n := r.bus.Node()
	d, err := can.NewDriver(n, append([]can.Option{can.WithClock(r.clock)}, opts...)...)
	if err != nil {
		r.t.Fatal(err)
	}
	v := &vnode{d: d, n: n}
	r.nodes = append(r.nodes, v)
	return v
}

// pair adds the two ends of a link with the identifiers 0x100 and 0x101.
func (r *vrig) pair(opts ...can.Option) (a, b *vnode) {
	return r.add(append([]can.Option{can.WithIDs(0x100, 0x101)}, opts...)...), r.add(append([]can.Option{can.WithIDs(0x101, 0x100)}, opts...)...)
}

// run steps the bus and the drivers ms milliseconds.
func (r *vrig) run(ms int) {
	ss := make([]sim.Stepper, len(r.nodes))
	for i, n := range r.nodes {
		ss[i] = n
	}
	r.bus.RunFor(r.clock, ms, ss...)
}

// offer gives a unit of n bytes to the driver.
func (v *vnode) offer(t *testing.T, n int, seed byte) []byte {
	t.Helper()
	u := make([]byte, n)
	for i := range u {
		u[i] = seed + byte(i*3)
	}
	if err := v.d.Offer(u); err != nil {
		t.Fatalf("offer of %d bytes: %v", n, err)
	}
	return u
}
