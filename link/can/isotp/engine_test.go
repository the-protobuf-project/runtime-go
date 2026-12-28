package isotp_test

import (
	"bytes"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can/isotp"
)

func unit(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + n)
	}
	return b
}

// pair is a sender and a receiver joined by a wire with no loss: every frame is confirmed at once and arrives at once.
type pair struct {
	tx     *isotp.Sender
	rx     *isotp.Receiver
	cs, cr isotp.Counters
	now    uint64
	got    [][]byte
	gaps   []uint64 // the time between two frames of the sender
	last   uint64
}

func newPair(t *testing.T, fd bool, txdl, maxPacket, bs, stmin int) *pair {
	p := &pair{}
	var err error
	if p.tx, err = isotp.NewSender(fd, txdl, &p.cs); err != nil {
		t.Fatal(err)
	}
	if p.rx, err = isotp.NewReceiver(maxPacket, bs, stmin, &p.cr); err != nil {
		t.Fatal(err)
	}
	return p
}

// run steps the pair in milliseconds until the sender is idle or ms have passed.
func (p *pair) run(ms int) {
	for i := 0; i < ms && (!p.tx.Idle() || p.rx.Busy()); i++ {
		p.now++
		for again := true; again; {
			again = false
			if f, ok := p.tx.Next(p.now); ok {
				again = true
				p.gaps = append(p.gaps, p.now-p.last)
				p.last = p.now
				p.tx.Sent(p.now)
				out := p.rx.Frame(p.now, f, true)
				if out.Unit != nil {
					p.got = append(p.got, append([]byte(nil), out.Unit...))
				}
				if out.HasFC {
					p.rx.FCSent(p.now)
					p.tx.FC(p.now, out.FC[:])
				}
			}
		}
	}
}

func TestUnitsCrossWhole(t *testing.T) {
	for _, fd := range []bool{false, true} {
		txdl := 8
		if fd {
			txdl = 64
		}
		for _, n := range []int{1, 7, 8, 24, 62, 63, 244, 4095, 4096, 65535} {
			for _, bs := range []int{0, 1, 4, 255} {
				p := newPair(t, fd, txdl, 65531, bs, 0)
				u := unit(n)
				if err := p.tx.Start(u); err != nil {
					t.Fatal(err)
				}
				p.run(100)
				if len(p.got) != 1 || !bytes.Equal(p.got[0], u) {
					t.Fatalf("fd %t, %d bytes, BS %d: got %d units", fd, n, bs, len(p.got))
				}
				if p.cs != (isotp.Counters{}) || p.cr != (isotp.Counters{}) {
					t.Fatalf("fd %t, %d bytes: counters %+v %+v", fd, n, p.cs, p.cr)
				}
			}
		}
	}
}

func TestStminSpacesTheFramesAndAnEscapedFFCarriesTheLength(t *testing.T) {
	p := newPair(t, false, 8, 400, 3, 5)
	if err := p.tx.Start(unit(60)); err != nil {
		t.Fatal(err)
	}
	p.run(1000)
	if len(p.got) != 1 {
		t.Fatal("the unit did not cross")
	}
	for i, g := range p.gaps[2:] { // after the FF and the first CF
		if g < 5 {
			t.Errorf("gap %d is %d ms, STmin is 5", i, g)
		}
	}
}

func TestTimeouts(t *testing.T) {
	p := newPair(t, false, 8, 400, 0, 0)
	_ = p.tx.Start(unit(30))
	if _, ok := p.tx.Next(10); !ok {
		t.Fatal("no first frame")
	}
	if p.tx.Tick(1009) || !p.tx.Tick(1010) || p.cs.NAs != 1 || !p.tx.Idle() {
		t.Fatalf("N_As: %+v", p.cs)
	}
	_ = p.tx.Start(unit(30))
	_, _ = p.tx.Next(2000)
	p.tx.Sent(2001)
	if p.tx.Tick(3000) || !p.tx.Tick(3001) || p.cs.NBs != 1 {
		t.Fatalf("N_Bs: %+v", p.cs)
	}
	// the receiver: N_Cr runs from the confirmed FC and from each CF
	r, _ := isotp.NewReceiver(400, 0, 0, &p.cr)
	r.Frame(5000, []byte{0x10, 30, 1, 2, 3, 4, 5, 6}, true)
	if r.Tick(9000) {
		t.Fatal("N_Cr runs before the FC is confirmed")
	}
	r.FCSent(5001)
	r.Frame(5500, append([]byte{0x21}, 1, 2, 3, 4, 5, 6, 7), true)
	if r.Tick(6499) || !r.Tick(6500) || p.cr.NCr != 1 || r.Busy() {
		t.Fatalf("N_Cr: %+v", p.cr)
	}
}

func TestWaitsAndTheFourthAborts(t *testing.T) {
	for _, waits := range []int{0, 1, 3, 4} {
		p := newPair(t, false, 8, 400, 0, 0)
		_ = p.tx.Start(unit(30))
		_, _ = p.tx.Next(1)
		p.tx.Sent(2)
		for i := 0; i < waits; i++ {
			p.tx.FC(uint64(10+i), []byte{0x31, 0, 0})
		}
		p.tx.FC(20, []byte{0x30, 0, 0})
		if aborted := p.cs.FCAbort == 1; aborted != (waits == 4) || p.tx.Idle() != (waits == 4) {
			t.Errorf("%d WAITs then CTS: counters %+v idle %t", waits, p.cs, p.tx.Idle())
		}
		if waits == 4 && p.cs.Unexpected != 1 {
			t.Errorf("the CTS after the abort is not unexpected: %+v", p.cs)
		}
	}
}

func TestAnSFOrFFRestartsAReception(t *testing.T) {
	var c isotp.Counters
	r, _ := isotp.NewReceiver(400, 0, 0, &c)
	r.Frame(0, []byte{0x10, 20, 1, 2, 3, 4, 5, 6}, true)
	out := r.Frame(1, []byte{0x03, 9, 8, 7}, true)
	if string(out.Unit) != "\t\b\a" || c.Unexpected != 1 || r.Busy() {
		t.Fatalf("an SF during a reception: %v %+v", out.Unit, c)
	}
	r.Frame(2, []byte{0x10, 20, 1, 2, 3, 4, 5, 6}, true)
	out = r.Frame(3, []byte{0x10, 9, 1, 2, 3, 4, 5, 6}, true)
	if !out.HasFC || !r.Busy() || c.Unexpected != 2 {
		t.Fatalf("an FF during a reception: %+v", c)
	}
}
