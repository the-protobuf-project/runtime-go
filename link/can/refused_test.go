package can_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can"
)

var (
	errIO          = fmt.Errorf("scripted: the controller is in bus-off: %w", can.ErrBusOff)
	errUnsupported = fmt.Errorf("scripted: no such format: %w", link.ErrUnsupported)
)

// driver makes a driver of the port with the identifiers 0x100 (sent) and 0x101 (received).
func driver(t *testing.T, p can.Port) *can.Driver {
	t.Helper()
	d, err := can.NewDriver(p, can.WithIDs(0x100, 0x101))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// passEvery runs the driver at each millisecond from the time from up to and including to.
func passEvery(d *can.Driver, from, to uint64) {
	for now := from; now <= to; now++ {
		d.Pass(now)
	}
}

// WOULD_BLOCK is not a failure: the frame stays with the engine and is offered again at every pass, the same
// bytes, until the port takes it; then the unit goes on with the next frame and nothing is counted. (spec.md 4.8)
func TestRefusedWriteWouldBlockIsOfferedAgain(t *testing.T) {
	p := newScripted(func(n int) error {
		if n <= 5 || n == 8 {
			return can.ErrQueueFull
		}
		return nil
	})
	d := driver(t, p)
	unit := make([]byte, 20) // an FF and two CFs
	for i := range unit {
		unit[i] = byte(i + 1)
	}
	if err := d.Offer(unit); err != nil {
		t.Fatal(err)
	}
	for now := uint64(0); now < 5; now++ {
		d.Pass(now)
		if d.Due() != now+1 {
			t.Errorf("a refused frame is offered again at the next ms: Due is %d at %d", d.Due(), now)
		}
	}
	d.Pass(5)
	if len(p.offered) != 6 || p.offered[0].Data[0] != 0x10 {
		t.Fatalf("%d offers, the first %v: the FF is offered 5 times and taken at the sixth", len(p.offered), p.offered[0].Data)
	}
	for _, f := range p.offered {
		if !bytes.Equal(f.Data, p.offered[0].Data) {
			t.Fatalf("the frame changed between offers: %v and %v", f.Data, p.offered[0].Data)
		}
	}
	p.confirm()
	p.receive(0x30, 0, 0)
	d.Pass(6) // the CF 1 is offered and taken
	d.Pass(7)
	p.confirm()
	d.Pass(8) // CF 2: refused once (the 8th write), then taken
	d.Pass(9)
	if len(p.offered) != 9 || p.offered[6].Data[0] != 0x21 || p.offered[7].Data[0] != 0x22 || p.offered[8].Data[0] != 0x22 {
		t.Fatalf("the CFs: %d offers %v", len(p.offered), p.offered[6:])
	}
	p.confirm()
	d.Pass(10)
	if !d.Idle() || d.Counters().NAs+d.Counters().NBs != 0 {
		t.Errorf("idle %t, counters %+v", d.Idle(), d.Counters())
	}
}

// N_As runs from the first offer: a queue that stays full ends the transfer by N_As at 1000 ms, counted, and the
// frame is not offered again.
func TestRefusedWriteThatNeverClearsEndsByNAs(t *testing.T) {
	p := newScripted(func(int) error { return can.ErrQueueFull })
	d := driver(t, p)
	_ = d.Offer([]byte{1, 2, 3})
	passEvery(d, 10, 1009)
	if d.Counters().NAs != 0 || d.Idle() || len(p.offered) != 1000 {
		t.Fatalf("at 999 ms after the first offer: counters %+v, idle %t, %d offers", d.Counters(), d.Idle(), len(p.offered))
	}
	d.Pass(1010)
	if d.Counters().NAs != 1 || !d.Idle() {
		t.Fatalf("at 1000 ms: counters %+v, idle %t", d.Counters(), d.Idle())
	}
	n := len(p.offered)
	passEvery(d, 1011, 1100)
	if len(p.offered) != n || d.Due() != ^uint64(0) {
		t.Errorf("a frame was offered after the abort: %d offers, Due %d", len(p.offered), d.Due())
	}
}

// IO (bus-off or stopped): the transfer ends and the unit is lost, nothing is counted for the frame, it is not
// offered again; the state event of the port takes the transport down and counts CAN_BUS_OFF.
func TestRefusedWriteIOEndsTheTransferAndTheStateEventTakesTheTransportDown(t *testing.T) {
	for _, multi := range []bool{false, true} {
		p := newScripted(func(n int) error {
			if n == 1 && multi {
				return nil
			}
			return errIO
		})
		d := driver(t, p)
		_ = d.Offer(make([]byte, map[bool]int{false: 3, true: 20}[multi]))
		d.Pass(0)
		if multi {
			p.confirm()
			p.receive(0x30, 0, 0)
			d.Pass(1)
		}
		passEvery(d, 2, 50)
		if want := map[bool]int{false: 1, true: 2}[multi]; len(p.offered) != want || !d.Idle() || !d.Up() {
			t.Fatalf("multi %t: %d offers (want %d), idle %t, up %t", multi, len(p.offered), want, d.Idle(), d.Up())
		}
		if c := d.Counters(); c.NAs != 0 || c.BusOff != 0 {
			t.Errorf("multi %t: counters %+v", multi, c)
		}
		p.evs = append(p.evs, can.Event{Kind: can.EvState, State: can.BusOff})
		d.Pass(51)
		if d.Up() || d.Counters().BusOff != 1 {
			t.Errorf("multi %t: after the state event: up %t, counters %+v", multi, d.Up(), d.Counters())
		}
	}
}

// UNSUPPORTED (a format the port lacks): the transfer ends at once, the unit is lost and CAN_N_AS counts it; the
// frame is not offered again, and the transport stays up.
func TestRefusedWriteUnsupportedEndsTheTransferAndCountsNAs(t *testing.T) {
	for _, multi := range []bool{false, true} {
		p := newScripted(func(n int) error {
			if n == 1 && multi {
				return nil
			}
			return errUnsupported
		})
		d := driver(t, p)
		_ = d.Offer(make([]byte, map[bool]int{false: 3, true: 20}[multi]))
		d.Pass(0)
		if multi {
			p.confirm()
			p.receive(0x30, 0, 0)
			d.Pass(1)
		}
		passEvery(d, 2, 50)
		if want := map[bool]int{false: 1, true: 2}[multi]; len(p.offered) != want || !d.Idle() || !d.Up() || d.Counters().NAs != 1 {
			t.Errorf("multi %t: %d offers (want %d), idle %t, up %t, counters %+v", multi, len(p.offered), want, d.Idle(), d.Up(), d.Counters())
		}
	}
}
