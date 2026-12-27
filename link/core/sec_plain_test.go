package core

import (
	"math/rand"
	"testing"
)

// naiveWindow is the replay rule of spec.md section 3.7 written the long way.
type naiveWindow struct {
	seen map[uint32]bool
	hi   uint32
	any  bool
}

func (n *naiveWindow) fresh(c uint32) bool {
	switch {
	case !n.any || c > n.hi:
		return true
	case c == n.hi || n.hi-c > 64:
		return false
	}
	return !n.seen[c]
}

func (n *naiveWindow) mark(c uint32) {
	if !n.any || c > n.hi {
		n.hi, n.any = c, true
	}
	n.seen[c] = true
}

func TestReplayWindowAgainstTheLongWay(t *testing.T) {
	rnd := rand.New(rand.NewSource(7))
	for run := 0; run < 200; run++ {
		var w replayWindow
		n := naiveWindow{seen: map[uint32]bool{}}
		base := uint32(rnd.Intn(3)) * 0xFFFFFF00
		for i := 0; i < 300; i++ {
			c := base + uint32(rnd.Intn(200))
			if run%4 == 0 {
				c = uint32(i/2 + rnd.Intn(8))
			}
			if got, want := w.fresh(c), n.fresh(c); got != want {
				t.Fatalf("run %d step %d counter %d: fresh %v, want %v", run, i, c, got, want)
			}
			if n.fresh(c) {
				w.mark(c)
				n.mark(c)
			}
		}
		w.clear()
		if !w.fresh(0) || w.seen {
			t.Fatal("clear")
		}
	}
}

func TestPlainDroppedAtAKeyedSide(t *testing.T) {
	g := openPair(t)
	setup := []byte{0x12, 0x00, 0x01, 0x01, 0x06, 0x03, 0x00, 0x7F, 0xBE, 0xBB, 0x14, 0x02, 0x04, 0xE5, 0xAF, 0xA9, 0xBC, 0x03, 0x01, 0x01}
	data := []byte{0x11, 0x01, 0x00, 0x00, 0x01, 'x'} // a plain publish
	ack := []byte{0x20, 0x00, 0x00}
	for _, u := range [][]byte{setup, data, ack} {
		g.must(g.c[1].Receive(append([]byte(nil), u...), g.now))
	}
	if got := g.count(1, DropPlain); got != 3 {
		t.Fatalf("PLAIN %d, want 3", got)
	}
	if len(g.r[1].messages) != 0 || g.c[1].State() != StateOpen {
		t.Fatal("a plain packet had an effect")
	}
}
