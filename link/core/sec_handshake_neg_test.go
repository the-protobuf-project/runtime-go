package core

import (
	"fmt"
	"testing"
)

// The negative tests of the handshake over a pair of cores and a wire that the
// test changes: wrong key, unknown key_id, every changed byte of a HELLO and of
// a SECURE message, downgrade, the all-zero and the rejected X25519 result, the
// unit floor and a required side against an off side. Every run also checks (in
// pump) that no plain unit leaves a required side but a HELLO, a SECURE message
// and an ACK of channel 0.

func (g *secRig) neverOpens(what string) {
	g.t.Helper()
	if g.opened(0) || g.opened(1) || g.c[0].State() == StateOpen || g.c[1].State() == StateOpen {
		g.t.Fatalf("%s: a session opened", what)
	}
}

func TestWrongKey(t *testing.T) {
	other := okSide(t)
	other.keys = map[uint8][keyLen]byte{1: {9}}
	g := newSecRig(t, okSide(t), other)
	g.start()
	g.neverOpens("wrong key")
	for side := 0; side < 2; side++ {
		if r := g.refused(side); len(r) != 1 || r[0] != ackAuth {
			t.Fatalf("side %d: refused %v, want one AUTH", side, r)
		}
		if g.c[side].State() != StateEstablished || g.c[side].sec.keyed {
			t.Fatalf("side %d: %v keyed %v", side, g.c[side].State(), g.c[side].sec.keyed)
		}
	}
	if g.count(0, DropAuth) != 1 {
		t.Fatalf("AUTH counted %d times at the responder", g.count(0, DropAuth))
	}
	g.advance(10000) // setup_timeout ends the session and a new one starts: one quiet retry
	if !g.r[0].has(EventLost) || !g.r[1].has(EventLost) {
		t.Fatal("setup_timeout did not end the session")
	}
	g.neverOpens("wrong key, after the timeout")
}

func TestUnknownKeyID(t *testing.T) {
	resp := okSide(t)
	resp.keys = map[uint8][keyLen]byte{2: testKey}
	g := newSecRig(t, resp, okSide(t))
	g.start()
	g.neverOpens("unknown key_id")
	for side := 0; side < 2; side++ {
		if r := g.refused(side); len(r) != 1 || r[0] != ackUnknownID {
			t.Fatalf("side %d: refused %v, want one UNKNOWN_ID", side, r)
		}
	}
	// the initiator has no key for its own key_id: it does not start
	init := okSide(t)
	init.keys = nil
	g = newSecRig(t, okSide(t), init)
	g.start()
	g.neverOpens("no own key")
	if r := g.refused(1); len(r) != 1 || r[0] != ackUnknownID || len(g.refused(0)) != 0 {
		t.Fatalf("refused %v and %v", g.refused(0), g.refused(1))
	}
	for _, u := range g.sent[1] {
		if isSecure(u) {
			t.Fatal("a side without its own key sent a SECURE message")
		}
	}
	if g.c[1].sec.hs.e != ([keyLen]byte{}) || g.crypto[1].pairs != 0 {
		t.Fatal("the key pair was asked for although the side did not start")
	}
}

func TestEveryByteOfAHelloChanged(t *testing.T) {
	bytes := []int{1, 10, 11, 12, 13, 14, 15, 16, 17}
	for side := 0; side < 2; side++ {
		for _, i := range bytes {
			for _, mask := range []byte{0x01, 0x80} {
				g := newSecRig(t, okSide(t), okSide(t))
				g.mut = func(from int, u []byte) [][]byte {
					if from == side && u[0]>>4&3 == 0 {
						u[i] ^= mask
					}
					return [][]byte{u}
				}
				g.start()
				g.neverOpens(fmt.Sprintf("HELLO of side %d, byte %d, mask %02x", side, i, mask))
				for s := 0; s < 2; s++ {
					if g.c[s].sec.keyed {
						t.Fatalf("side %d keyed after a changed HELLO (side %d, byte %d, mask %02x)", s, side, i, mask)
					}
				}
			}
		}
	}
}

func TestEveryByteOfASecureMessageChanged(t *testing.T) {
	want := map[int]int{3: ackUnsupported, 4: ackUnknownID} // suite, key_id; every other byte is AUTH
	for from := 0; from < 2; from++ {                       // 1: message 1 of the initiator, 0: message 2 of the responder
		for i := 3; i < 3+secMsgLen; i++ {
			for _, mask := range []byte{0x01, 0x80} {
				g := newSecRig(t, okSide(t), okSide(t))
				g.mut = func(f int, u []byte) [][]byte {
					if f == from && isSecure(u) {
						u[i] ^= mask
					}
					return [][]byte{u}
				}
				g.start()
				g.neverOpens("SECURE message")
				w, ok := want[i]
				if !ok {
					w = ackAuth
				}
				if from == 0 && g.c[0].sec.keyed {
					// the responder holds keys until the final ACK of its message 2 refuses them
					t.Fatalf("message 2 byte %d mask %02x: the responder is keyed after the refusal", i, mask)
				}
				for side := 0; side < 2; side++ {
					if r := g.refused(side); len(r) != 1 || r[0] != int32(w) {
						t.Fatalf("message from %d, byte %d, mask %02x: side %d refused %v, want %d", from, i, mask, side, r, w)
					}
				}
			}
		}
	}
}

func TestSecureMessageOfTheWrongLength(t *testing.T) {
	for from := 0; from < 2; from++ {
		for _, delta := range []int{-1, 1} {
			g := newSecRig(t, okSide(t), okSide(t))
			g.mut = func(f int, u []byte) [][]byte {
				if f == from && isSecure(u) {
					if delta < 0 {
						u = u[:len(u)-1]
					} else {
						u = append(u, 0)
					}
				}
				return [][]byte{u}
			}
			g.start()
			g.neverOpens("wrong length")
			if r := g.refused(1 - from); len(r) != 1 || r[0] != ackMalformed {
				t.Fatalf("message from %d, %+d: refused %v, want MALFORMED", from, delta, r)
			}
		}
	}
}
