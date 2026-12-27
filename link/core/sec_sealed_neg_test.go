package core

import (
	"encoding/binary"
	"testing"
)

// The negative tests of the SEALED path (spec.md sections 3.7 and 10.5). A wire
// that holds units back lets a test replay, reorder and change them.

func isSealed(u []byte) bool { return u[0]>>4&3 == 3 }

// holdWire keeps every SEALED unit of a side in held and delivers nothing of them.
func (g *secRig) holdWire(from int, held *[][]byte) {
	g.mut = func(f int, u []byte) [][]byte {
		if f == from && isSealed(u) {
			*held = append(*held, u)
			return nil
		}
		return [][]byte{u}
	}
}

// opened returns an open protected pair and the number of messages seen at b.
func openPair(t *testing.T) *secRig {
	g := newSecRig(t, okSide(t), okSide(t))
	g.start()
	if g.c[0].State() != StateOpen || g.c[1].State() != StateOpen {
		t.Fatal("not open")
	}
	return g
}

func (g *secRig) publish(from int, id int, payload string) {
	g.t.Helper()
	g.must(g.c[from].Publish(id, 32, false, []byte(payload), g.now))
}

func TestSealedReplayAndReorder(t *testing.T) {
	g := openPair(t)
	var held [][]byte
	g.holdWire(0, &held)
	for i := 0; i < 3; i++ {
		g.publish(0, 1, string(rune('a'+i)))
		g.pump()
	}
	if len(held) < 3 {
		t.Fatalf("held %d units", len(held))
	}
	order := []int{2, 0, 1}
	for _, i := range order {
		g.must(g.c[1].Receive(append([]byte(nil), held[i]...), g.now))
	}
	if g.count(1, DropReplay)+g.count(1, DropAuth) != 0 {
		t.Fatal("a reordered packet inside the window was dropped by the seal")
	}
	n := len(g.r[1].messages) // what the link above does with the order is its own rule
	for _, u := range held[:3] {
		g.must(g.c[1].Receive(append([]byte(nil), u...), g.now))
	}
	if g.count(1, DropReplay) != 3 || len(g.r[1].messages) != n {
		t.Fatalf("replays: REPLAY %d, messages %d of %d", g.count(1, DropReplay), len(g.r[1].messages), n)
	}
}

func TestSealedCounterWindow(t *testing.T) {
	g := openPair(t)
	var held [][]byte
	g.holdWire(0, &held)
	for _, ctr := range []uint32{100, 36, 35, 101} {
		g.c[0].sec.sendCtr = ctr
		g.publish(0, 1, "x")
		g.pump()
		g.must(g.c[1].Receive(held[len(held)-1], g.now))
	}
	// 100 and 101 are fresh; 36 is hi - 64, the last counter inside (spec.md section 3.7); 35 is below it
	if got := g.count(1, DropReplay); got != 1 || len(g.r[1].messages) != 3 {
		t.Fatalf("REPLAY %d, messages %d, want 1 and 3", got, len(g.r[1].messages))
	}
}

func TestSealedEveryByteChanged(t *testing.T) {
	g := openPair(t)
	var held [][]byte
	g.holdWire(0, &held)
	g.publish(0, 1, "payload")
	g.pump()
	orig := held[0]
	for i := range orig {
		for _, mask := range []byte{0x01, 0x10, 0x80} {
			u := append([]byte(nil), orig...)
			u[i] ^= mask
			before := len(g.r[1].messages)
			drops := g.count(1, DropAuth) + g.count(1, DropReplay) + g.count(1, DropReservedFlag) + g.count(1, DropBadType) + g.count(1, DropTruncated)
			g.must(g.c[1].Receive(u, g.now))
			if len(g.r[1].messages) != before {
				t.Fatalf("byte %d mask %02x: a changed packet was delivered", i, mask)
			}
			if i >= 5 && g.count(1, DropAuth) != drops-g.count(1, DropReplay)-g.count(1, DropReservedFlag)-g.count(1, DropBadType)-g.count(1, DropTruncated)+1 {
				t.Fatalf("byte %d mask %02x: not counted AUTH", i, mask)
			}
		}
	}
	// the changes marked nothing: the original is still accepted once
	g.must(g.c[1].Receive(orig, g.now))
	g.must(g.c[1].Receive(orig, g.now))
	if len(g.r[1].messages) != 1 || g.count(1, DropReplay) < 1 {
		t.Fatalf("the original: %d messages", len(g.r[1].messages))
	}
	if g.c[1].State() != StateOpen {
		t.Fatal("the session did not survive the changed packets")
	}
}

func TestSealedTruncatedAndFlags(t *testing.T) {
	g := openPair(t)
	var held [][]byte
	g.holdWire(0, &held)
	g.publish(0, 1, "payload")
	g.pump()
	for n := 6; n < minSealedLen; n++ {
		g.must(g.c[1].Receive(append([]byte(nil), held[0][:n]...), g.now))
	}
	if got := g.count(1, DropTruncated); got != uint32(minSealedLen-6) {
		t.Fatalf("TRUNCATED %d, want %d", got, minSealedLen-6)
	}
	u := append([]byte(nil), held[0]...)
	u[0] |= 1
	g.must(g.c[1].Receive(u, g.now))
	if g.count(1, DropReservedFlag) != 1 || len(g.r[1].messages) != 0 {
		t.Fatal("a flag bit on a SEALED packet was not dropped as RESERVED_FLAG")
	}
}

// sealInner seals a packet that the keyed side a never builds, with its own key.
func (g *secRig) sealInner(from int, ctr uint32, inner []byte) []byte {
	g.t.Helper()
	s := &g.c[from].sec
	out, err := s.cfg.Crypto.Seal(nil, &s.sendKey, nonceOf(ctr), nil, inner)
	g.must(err)
	u := append([]byte{0x30, 0, 0, 0, 0}, out...)
	binary.LittleEndian.PutUint32(u[1:], ctr)
	return u
}

func TestSealedInnerTypes(t *testing.T) {
	g := openPair(t)
	pad := make([]byte, 20)
	for i, inner := range [][]byte{
		append([]byte{0x00}, pad...), // a HELLO inside
		append([]byte{0x30}, pad...), // a SEALED packet inside
		append([]byte{0x40}, pad...), // format 1
		append([]byte{0x80}, pad...), // format 2
		append([]byte{0xC0}, pad...), // format 3
	} {
		u := g.sealInner(0, uint32(1000+i), inner)
		g.must(g.c[1].Receive(u, g.now))
		g.must(g.c[1].Receive(u, g.now))
	}
	if g.count(1, DropBadType) != 5 || g.count(1, DropReplay) != 5 {
		t.Fatalf("BAD_TYPE %d, REPLAY %d, want 5 and 5 (the tag was good, so the counter is marked)", g.count(1, DropBadType), g.count(1, DropReplay))
	}
	if g.c[1].State() != StateOpen {
		t.Fatal("the session did not survive")
	}
}

func TestSealedCounterEnds(t *testing.T) {
	g := openPair(t)
	g.c[0].sec.sendCtr = 0xFFFFFFFE
	g.publish(0, 1, "last")
	g.pump()
	if len(g.r[1].messages) != 1 {
		t.Fatal("the last counter was not used")
	}
	g.publish(0, 1, "more")
	before := len(g.sent[0])
	g.pump()
	if g.c[0].State() == StateOpen || len(g.r[0].events) == 0 || g.r[0].events[len(g.r[0].events)-1] != (Event{Code: EventLost, Arg: int32(LostSecurity)}) {
		t.Fatalf("after the last counter: %v %v", g.c[0].State(), g.r[0].log)
	}
	for _, u := range g.sent[0][before:] {
		if isSealed(u) {
			t.Fatal("a packet with the counter FFFFFFFF was built")
		}
	}
}
