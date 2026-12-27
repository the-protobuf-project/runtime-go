package core

import (
	"bytes"
	"errors"
	"testing"
)

func TestProtectedPairOpens(t *testing.T) {
	g := newSecRig(t, okSide(t), okSide(t))
	g.start()
	if g.c[0].State() != StateOpen || g.c[1].State() != StateOpen {
		t.Fatalf("not open: %v %v", g.c[0].State(), g.c[1].State())
	}
	if len(g.refused(0))+len(g.refused(1)) != 0 || g.r[0].has(EventSecurityDiffers) || g.r[1].has(EventSecurityDiffers) {
		t.Fatal("a refusal or a difference was reported")
	}
	if !g.c[1].sec.initiator || g.c[0].sec.initiator {
		t.Fatal("the larger nonce is the initiator")
	}
	// a message both ways, and a call, travel sealed
	g.must(g.c[0].Publish(1, 32, true, []byte("sealed hello"), g.now))
	g.pump()
	if len(g.r[1].messages) != 1 || !bytes.Equal(g.r[1].messages[0].Payload, []byte("sealed hello")) {
		t.Fatalf("message not delivered: %v", g.r[1].log)
	}
	for side := 0; side < 2; side++ {
		for _, u := range g.sent[side] {
			if bytes.Contains(u, []byte("sealed hello")) {
				t.Fatal("the payload went in clear")
			}
		}
	}
	if g.count(0, DropPlain)+g.count(1, DropNoKeys)+g.count(0, DropReplay)+g.count(1, DropAuth) != 0 {
		t.Fatal("a drop was counted in a clean session")
	}
}

func TestOffSideCountsNoSecurityCounter(t *testing.T) {
	g := newSecRig(t, secSide{off: true}, secSide{off: true})
	g.start()
	if g.c[0].State() != StateOpen {
		t.Fatal("two off sides do not open")
	}
	sealed := append([]byte{0x30, 0, 0, 0, 0}, make([]byte, 30)...)
	for i := 0; i < 2; i++ {
		g.must(g.c[0].Receive(sealed, g.now))
	}
	if g.count(0, DropBadType) != 2 || g.count(0, DropPlain)+g.count(0, DropNoKeys)+g.count(0, DropReplay)+g.count(0, DropAuth) != 0 {
		t.Fatalf("an off side: BAD_TYPE %d", g.count(0, DropBadType))
	}
	if len(g.r[0].events) != 1 { // OPEN only
		t.Fatalf("events: %v", g.r[0].log)
	}
}

func TestPingNeedsKeys(t *testing.T) {
	g := newSecRig(t, okSide(t), okSide(t))
	g.mut = dropSecure // ESTABLISHED, and no SECURE message ever arrives
	g.start()
	if g.c[0].State() != StateEstablished || g.c[1].State() != StateEstablished {
		t.Fatalf("not established: %v %v", g.c[0].State(), g.c[1].State())
	}
	for side := 0; side < 2; side++ {
		if err := g.c[side].Ping(g.now); !errors.Is(err, ErrNotOpen) {
			t.Fatalf("side %d: a required side that is not keyed took a PING: %v", side, err)
		}
	}
}

func TestKeysAreWipedWhenTheSessionEnds(t *testing.T) {
	g := newSecRig(t, okSide(t), okSide(t))
	g.start()
	var zero [keyLen]byte
	if g.c[0].sec.sendKey == zero || g.c[0].sec.recvKey == zero {
		t.Fatal("no keys in an open session")
	}
	g.must(g.c[0].TransportDown(g.now))
	s := &g.c[0].sec
	if s.sendKey != zero || s.recvKey != zero || s.hs.sym.h != zero || s.hs.sym.ck != zero || s.hs.sym.k != zero || s.hs.e != zero || s.keyed {
		t.Fatal("a key is left after the session ended")
	}
	// a local close keeps the send key for the CLOSE and wipes it when taken
	g2 := newSecRig(t, okSide(t), okSide(t))
	g2.start()
	g2.must(g2.c[1].Close(0, g2.now))
	if g2.c[1].sec.sendKey == zero || g2.c[1].sec.recvKey != zero {
		t.Fatal("the close should keep only the send key")
	}
	g2.pump()
	if g2.c[1].sec.sendKey != zero {
		t.Fatal("the send key is left after the CLOSE was taken")
	}
	if g2.c[0].State() != StateHello || !g2.r[0].has(EventLost) {
		t.Fatalf("the sealed CLOSE did not close: %v", g2.r[0].log)
	}
}
