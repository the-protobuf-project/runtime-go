package can_test

import (
	"bytes"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can"
)

// ff is the first frame of a unit of 20 bytes; cf1 and cf2 are its two CFs.
var (
	ff  = []byte{0x10, 20, 1, 2, 3, 4, 5, 6}
	cf1 = []byte{0x21, 7, 8, 9, 10, 11, 12, 13}
	cf2 = []byte{0x22, 14, 15, 16, 17, 18, 19, 20}
)

// An FC that the port refuses with WOULD_BLOCK is held and offered again at every pass; the reception then goes on
// (N_Cr runs from the confirmation), and the unit is complete after the two CFs.
func TestRefusedFCWouldBlockIsOfferedAgain(t *testing.T) {
	p := newScripted(func(n int) error {
		if n <= 3 {
			return can.ErrQueueFull
		}
		return nil
	})
	d := driver(t, p)
	p.receive(ff...)
	passEvery(d, 0, 3)
	if len(p.offered) != 4 || !bytes.Equal(p.offered[0].Data, []byte{0x30, 0, 0}) || !bytes.Equal(p.offered[3].Data, p.offered[0].Data) {
		t.Fatalf("%d offers: %v", len(p.offered), p.offered)
	}
	p.confirm()
	p.receive(cf1...)
	p.receive(cf2...)
	d.Pass(4)
	if n, ok := d.Peek(); !ok || n.Kind != can.NoticeUp {
		t.Fatalf("notice %+v", n)
	}
	d.Pop()
	n, ok := d.Peek()
	if !ok || n.Kind != can.NoticeUnit || len(n.Unit) != 20 || n.Unit[19] != 20 {
		t.Fatalf("the unit: %+v", n)
	}
	if c := d.Counters(); c.NAr+c.NCr+c.Unexpected != 0 {
		t.Errorf("counters %+v", c)
	}
}

// N_Ar runs from the first offer of the FC: a queue that stays full ends the reception at 1000 ms, counted
// CAN_N_AR, the FC is dropped and not offered again, and the CF that comes later is unexpected.
func TestRefusedFCThatNeverClearsEndsByNAr(t *testing.T) {
	p := newScripted(func(int) error { return can.ErrQueueFull })
	d := driver(t, p)
	p.receive(ff...)
	passEvery(d, 10, 1009)
	if d.Counters().NAr != 0 || len(p.offered) != 1000 {
		t.Fatalf("at 999 ms: counters %+v, %d offers", d.Counters(), len(p.offered))
	}
	d.Pass(1010)
	n := len(p.offered)
	p.receive(cf1...)
	passEvery(d, 1011, 1100)
	if c := d.Counters(); c.NAr != 1 || c.Unexpected != 1 || len(p.offered) != n || d.Due() != ^uint64(0) {
		t.Errorf("counters %+v, %d offers (was %d), Due %d", c, len(p.offered), n, d.Due())
	}
}

// IO and UNSUPPORTED on an FC end the reception at once and the FC is not offered again; UNSUPPORTED counts CAN_N_AR,
// IO counts nothing here (the state event of the port does).
func TestRefusedFCIOAndUnsupportedEndTheReception(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		nAr  uint64
	}{{"IO", errIO, 0}, {"UNSUPPORTED", errUnsupported, 1}} {
		p := newScripted(func(int) error { return c.err })
		d := driver(t, p)
		p.receive(ff...)
		d.Pass(0)
		p.receive(cf1...)
		passEvery(d, 1, 50)
		if got := d.Counters(); got.NAr != c.nAr || got.Unexpected != 1 || len(p.offered) != 1 || !d.Up() {
			t.Errorf("%s: counters %+v, %d offers, up %t", c.name, got, len(p.offered), d.Up())
		}
	}
}
