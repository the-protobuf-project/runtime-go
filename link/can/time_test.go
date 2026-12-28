package can_test

import (
	"bytes"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can"
	"github.com/the-protobuf-project/runtime-go/link/can/sim"
)

// A unit of 244 bytes on an idle bus takes the bits of the table of times of spec.md 4.8, to the bit.
func TestTimeOfOneUnitMatchesTheTable(t *testing.T) {
	for _, c := range []struct {
		name   string
		opts   []can.Option
		frames int
		bitsUs uint64 // microseconds on the bus
	}{
		{"classic 11-bit", nil, 36, 3956 * 2},
		{"classic 29-bit", []can.Option{can.WithExtended()}, 36, 4676 * 2},
		{"FD 64 bytes, BRS, 500 kbit/s and 2 Mbit/s", []can.Option{can.WithFD(true)}, 5, 1424},
	} {
		r := newVRig(t)
		a, b := r.pair(c.opts...)
		r.run(5)
		u := a.offer(t, 244, 1)
		r.run(30)
		if len(b.units) != 1 || !bytes.Equal(b.units[0], u) {
			t.Fatalf("%s: the unit did not cross", c.name)
		}
		if got := len(r.bus.Frames()); got != c.frames {
			t.Errorf("%s: %d frames on the bus, expected %d", c.name, got, c.frames)
		}
		if got := r.bus.BusyUs(); got != c.bitsUs {
			t.Errorf("%s: the bus carried frames for %d us, the table says %d", c.name, got, c.bitsUs)
		}
	}
}

// The first frame of a unit of 4096 bytes is the escape; 65535 crosses too, classic and FD.
func TestEscapeAndTheLargestUnit(t *testing.T) {
	for _, fd := range []bool{false, true} {
		opts := []can.Option{can.WithUnitSize(65535)}
		if fd {
			opts = append(opts, can.WithFD(true))
		}
		r := newVRig(t)
		a, b := r.pair(opts...)
		r.run(5)
		for _, n := range []int{4095, 4096, 65535} {
			u := a.offer(t, n, byte(n))
			r.run(3000 + n/8)
			if len(b.units) == 0 || !bytes.Equal(b.units[len(b.units)-1], u) {
				t.Fatalf("fd %t: a unit of %d bytes did not cross", fd, n)
			}
		}
		if c := b.d.Counters(); c.BadFrame+c.Seq+c.NCr != 0 || a.d.Counters().NBs != 0 {
			t.Errorf("fd %t: counters %+v", fd, c)
		}
	}
}

// Arbitration: the lowest identifier wins, and an 11-bit identifier beats a 29-bit one with the same base.
func TestArbitration(t *testing.T) {
	bus := sim.NewBus(500000, sim.WithRecording())
	x, y, z := bus.Node(), bus.Node(), bus.Node()
	for _, f := range []struct {
		n *sim.Node
		f can.Frame
	}{{x, can.Frame{ID: 0x200, Data: []byte{1}}}, {y, can.Frame{ID: 0x100, Data: []byte{2}}},
		{z, can.Frame{ID: 0x100 << 18, Ext: true, Data: []byte{3}}}} {
		if err := f.n.Write(f.f, 1); err != nil {
			t.Fatal(err)
		}
	}
	for ms := uint64(1); ms <= 3; ms++ {
		bus.Run(ms)
	}
	frames := bus.Frames()
	order := make([]byte, 0, len(frames))
	for _, l := range frames {
		order = append(order, l.Frame.Data[0])
	}
	if !bytes.Equal(order, []byte{2, 3, 1}) {
		t.Errorf("order on the bus %v, expected the 11-bit 0x100, then the 29-bit with the same base, then 0x200", order)
	}
}
