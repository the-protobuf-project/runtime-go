package core

import (
	"bytes"
	"testing"
)

// The provider that fails (spec.md section 10.3): a fault is made at every call
// of the crypto interface, at each side in turn, over a whole session: the
// handshake, a message each way and a close. Nothing may leave in clear, and the
// side must not carry on as if nothing happened.

const faultSecretA, faultSecretB = "secret payload from a", "secret payload from b"

// faultRun runs one session with the call number failAt of side side failing
// (failAt 0: no fault) and returns the rig and the calls made at each side after
// the handshake and at the end.
func faultRun(t *testing.T, side, failAt int) (g *secRig, calls [2][2]int, at faultAt) {
	a, b := okSide(t), okSide(t)
	sides := []*secSide{&a, &b}
	if failAt > 0 {
		sides[side].crypto.failAt = failAt
		sides[side].crypto.onFail = func() {
			c := g.c[side]
			at = faultAt{keyed: c.sec.keyed, closed: c.State() == StateClosed}
		}
	}
	g = newSecRig(t, a, b)
	g.start()
	for i := range calls {
		calls[i][0] = g.crypto[i].calls
	}
	for i, p := range []string{faultSecretA, faultSecretB} {
		_ = g.c[i].Publish(1, 32, true, []byte(p), g.now)
		g.pump()
	}
	_ = g.c[1].Close(0, g.now)
	g.pump()
	for i := range calls {
		calls[i][1] = g.crypto[i].calls
	}
	return g, calls, at
}

// faultAt is what a side was doing when its provider failed.
type faultAt struct{ keyed, closed bool }

func TestFailingProviderAtEveryCall(t *testing.T) {
	clean, calls, _ := faultRun(t, 0, 0)
	if !clean.r[0].has(EventOpen) || !clean.r[1].has(EventOpen) || len(clean.r[0].messages) != 1 || len(clean.r[1].messages) != 1 {
		t.Fatalf("the clean run did not run: %v %v", clean.r[0].log, clean.r[1].log)
	}
	for side := 0; side < 2; side++ {
		for n := 1; n <= calls[side][1]; n++ {
			g, _, at := faultRun(t, side, n)
			if !g.crypto[side].failed {
				t.Fatalf("side %d call %d: the fault was not reached", side, n)
			}
			for s := 0; s < 2; s++ {
				for _, u := range g.sent[s] {
					if bytes.Contains(u, []byte("secret")) {
						t.Fatalf("side %d call %d: a payload left in clear", side, n)
					}
				}
			}
			switch {
			case at.closed:
				// the CLOSE was not sealed: nothing left in clear, the side is closed
			case !at.keyed:
				g.neverOpensAfter(side, n)
			case g.crypto[side].trace[n-1] == "Seal":
				lost := false
				for _, e := range g.r[side].events {
					lost = lost || (e.Code == EventLost && e.Arg == int32(LostSecurity))
				}
				if !lost {
					t.Fatalf("side %d call %d: a seal failed and the session was not lost with the cause SECURITY: %v", side, n, g.r[side].log)
				}
			case g.count(side, DropAuth) == 0:
				t.Fatalf("side %d call %d: an open failed and no AUTH was counted", side, n)
			}
		}
	}
}

// neverOpensAfter checks that a fault in the handshake opened nothing and left no keys.
func (g *secRig) neverOpensAfter(side, n int) {
	g.t.Helper()
	g.neverOpens("a fault in the handshake")
	for s := 0; s < 2; s++ {
		k := &g.c[s].sec
		if k.sendKey != ([keyLen]byte{}) && k.keyed {
			g.t.Fatalf("side %d call %d: side %d is keyed after a fault", side, n, s)
		}
	}
	for s := 0; s < 2; s++ {
		for _, st := range g.refused(s) {
			if st != ackUnsupported && st != ackAuth {
				g.t.Fatalf("side %d call %d: refusal status %d", side, n, st)
			}
		}
	}
	if len(g.refused(0))+len(g.refused(1)) == 0 && g.c[0].sec.noStart == 0 && g.c[1].sec.noStart == 0 {
		g.t.Fatalf("side %d call %d: no refusal and no side that did not start", side, n)
	}
}
