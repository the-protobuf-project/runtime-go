package core

import "testing"

// More negative tests of the handshake: downgrade, X25519 results, the unit floor
// and a required side against an off side (spec.md sections 10.3, 10.6).

func TestDowngrade(t *testing.T) {
	// the SECURE bit cleared on the way: a hint at the receiver, and the HELLO field is bound in
	g := newSecRig(t, okSide(t), okSide(t))
	g.mut = func(from int, u []byte) [][]byte {
		if from == 0 && u[0]>>4&3 == 0 {
			u[15] &^= 2
		}
		return [][]byte{u}
	}
	g.start()
	g.neverOpens("SECURE bit cleared")
	if !g.r[1].has(EventSecurityDiffers) || g.r[0].has(EventSecurityDiffers) {
		t.Fatalf("SECURITY_DIFFERS: %v and %v", g.r[0].log, g.r[1].log)
	}
	if r := g.refused(0); len(r) != 1 || r[0] != ackAuth {
		t.Fatalf("the clearing was not found by the handshake: %v", r)
	}
	// every SECURE message removed: nothing opens, nothing plain is taken, the timeout ends the session
	g = newSecRig(t, okSide(t), okSide(t))
	g.mut = dropSecure
	g.start()
	g.advance(10000)
	g.neverOpens("SECURE messages removed")
	if !g.r[0].has(EventLost) || g.count(0, DropPlain)+g.count(1, DropPlain) != 0 {
		t.Fatal("removing the SECURE messages gave another result")
	}
}

func TestZeroAndRejectedX25519(t *testing.T) {
	for name, wrap := range map[string]func(Crypto) Crypto{
		"all zero": func(c Crypto) Crypto { return zeroDH{c} }, "rejected": func(c Crypto) Crypto { return rejectDH{c} },
	} {
		for side := 0; side < 2; side++ {
			bad, good := okSide(t), okSide(t)
			bad.crypto = &fixedCrypto{Crypto: wrap(baseCrypto(t)), random: true}
			var g *secRig
			if side == 0 {
				g = newSecRig(t, bad, good)
			} else {
				g = newSecRig(t, good, bad)
			}
			g.start()
			g.neverOpens(name)
			for s := 0; s < 2; s++ {
				if r := g.refused(s); len(r) != 1 || r[0] != ackAuth {
					t.Fatalf("%s at side %d: side %d refused %v, want one AUTH", name, side, s, r)
				}
				if g.c[s].sec.keyed || g.c[s].sec.sendKey != ([keyLen]byte{}) {
					t.Fatalf("%s at side %d: side %d keeps keys", name, side, s)
				}
			}
		}
	}
}

func TestUnitFloor(t *testing.T) {
	for _, mtus := range [][2]int{{40, 40}, {40, 244}, {244, 40}} {
		a, b := okSide(t), okSide(t)
		a.mtu, b.mtu = mtus[0], mtus[1]
		g := newSecRig(t, a, b)
		g.start()
		g.neverOpens("below the floor")
		for s := 0; s < 2; s++ {
			if r := g.refused(s); len(r) != 1 || r[0] != ackTooLarge {
				t.Fatalf("units %v: side %d refused %v, want TOO_LARGE", mtus, s, r)
			}
			for _, u := range g.sent[s] {
				if isSecure(u) {
					t.Fatalf("units %v: a SECURE message was sent below the floor", mtus)
				}
			}
		}
	}
	a, b := okSide(t), okSide(t)
	a.mtu, b.mtu = 41, 41
	g := newSecRig(t, a, b)
	g.start()
	if g.c[0].State() != StateOpen || g.c[1].State() != StateOpen {
		t.Fatalf("not open at 41: %v %v", g.c[0].State(), g.c[1].State())
	}
	// a unit size that falls below the floor loses the session with the cause MTU
	g = newSecRig(t, okSide(t), okSide(t))
	g.start()
	g.must(g.c[0].SetMTU(40, g.now))
	if g.c[0].State() != StateHello || g.r[0].events[len(g.r[0].events)-1].Arg != int32(LostMTU) {
		t.Fatalf("SetMTU(40): %v %v", g.c[0].State(), g.r[0].log)
	}
}

func TestRequiredAgainstOff(t *testing.T) {
	for req := 0; req < 2; req++ { // which of the two is required: the responder (0) or the initiator (1)
		var a, b secSide
		if req == 0 {
			a, b = okSide(t), secSide{off: true}
		} else {
			a, b = secSide{off: true}, okSide(t)
		}
		g := newSecRig(t, a, b)
		g.start()
		g.advance(10000)
		g.neverOpens("required against off")
		r, o := req, 1-req
		if !g.r[r].has(EventSecurityDiffers) {
			t.Errorf("required side %d: no SECURITY_DIFFERS", r)
		}
		if g.count(r, DropPlain) == 0 {
			t.Errorf("required side %d did not drop the plain SETUP of the off side", r)
		}
		for _, e := range g.r[o].events {
			if e.Code == EventSecurityRefused || e.Code == EventSecurityDiffers {
				t.Errorf("the off side reported %v", e)
			}
		}
		for _, c := range []Counter{DropPlain, DropNoKeys, DropReplay, DropAuth} {
			if g.count(o, c) != 0 {
				t.Errorf("the off side counted %v", c)
			}
		}
		if req == 1 {
			if r := g.refused(1); len(r) == 0 || r[0] != ackUnsupported {
				t.Errorf("the initiator against an off side: refused %v, want UNSUPPORTED", r)
			}
		}
	}
}

func TestNoKeysAndPlainBeforeKeys(t *testing.T) {
	g := newSecRig(t, okSide(t), okSide(t))
	g.mut = dropSecure
	g.start()
	sealed := append([]byte{0x30, 0, 0, 0, 0}, make([]byte, 30)...)
	g.must(g.c[0].Receive(sealed, g.now))
	setup := []byte{0x12, 0x00, 0x01, 0x01, 0x06, 0x03, 0x00, 0x7F, 0xBE, 0xBB, 0x14, 0x02, 0x04, 0xE5, 0xAF, 0xA9, 0xBC, 0x03, 0x01, 0x01}
	g.must(g.c[0].Receive(setup, g.now))
	g.must(g.c[0].Receive([]byte{0x20, 0x00, 0x05}, g.now)) // an ACK of channel 0 is processed
	if g.count(0, DropNoKeys) != 1 || g.count(0, DropPlain) != 1 || g.count(0, DropUnsolicitedAck) != 1 {
		t.Fatalf("NO_KEYS %d PLAIN %d UNSOLICITED_ACK %d", g.count(0, DropNoKeys), g.count(0, DropPlain), g.count(0, DropUnsolicitedAck))
	}
}
