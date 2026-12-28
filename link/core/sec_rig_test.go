package core

import (
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// secSide is one side of a protected pair of cores.
type secSide struct {
	off    bool // no Security: an off side
	keyID  uint8
	keys   map[uint8][keyLen]byte
	crypto *fixedCrypto
	mtu    int // 0: 244
	hook   trace.Tracer
	mask   trace.Mask
}

var testKey = [keyLen]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31}

func okSide(tb testing.TB) secSide {
	return secSide{keyID: 1, keys: map[uint8][keyLen]byte{1: testKey}, crypto: &fixedCrypto{Crypto: baseCrypto(tb), random: true}}
}

// secRig is two cores with a wire that a test can change. Core a has the
// smaller nonce (the Noise responder), core b the larger (the initiator).
type secRig struct {
	t      *testing.T
	c      [2]*Core
	r      [2]*rec
	crypto [2]*fixedCrypto
	req    [2]bool
	now    uint64
	sent   [2][][]byte
	mut    func(from int, unit []byte) [][]byte // what the wire delivers for a unit; nil: the unit
	wired  [2]int                               // units delivered to each side
}

func newSecRig(t *testing.T, a, b secSide) *secRig {
	t.Helper()
	g := &secRig{t: t, r: [2]*rec{{}, {}}}
	for i, s := range []secSide{a, b} {
		cfg, facts := defaultConfig(), defaultFacts()
		cfg.StreamWindow = 0
		cfg.Trace, cfg.TraceMask = s.hook, s.mask
		if s.mtu != 0 {
			facts.MTU, cfg.MaxPacket = s.mtu, s.mtu
		}
		if !s.off {
			keys := s.keys
			cfg.Security = &Security{Crypto: s.crypto, KeyID: s.keyID, Keys: func(id uint8, key *[keyLen]byte) bool {
				k, ok := keys[id]
				*key = k
				return ok
			}}
			g.crypto[i], g.req[i] = s.crypto, true
		}
		nonce := uint32(0x1111 * (i + 1))
		c, err := New(cfg, facts, func() uint32 { return nonce + 0x100 }, g.r[i])
		if err != nil {
			t.Fatal(err)
		}
		g.c[i] = c
	}
	return g
}

// start brings both transports up and moves units until the wire is quiet.
func (g *secRig) start() {
	g.t.Helper()
	for i, c := range g.c {
		if err := c.TransportUp(uint32(0x1111*(i+1)), g.now); err != nil {
			g.t.Fatal(err)
		}
	}
	g.pump()
}

func (g *secRig) must(err error) {
	g.t.Helper()
	if err != nil {
		g.t.Fatal(err)
	}
}

// leaks reports a plain unit that a required side must not send: everything but
// a HELLO, a SECURE message and an ACK of channel 0 is sealed (spec.md 3.7).
func plainLeak(unit []byte) bool {
	switch unit[0] >> 4 & 3 {
	case 0, 3:
		return false
	case 1:
		return unit[1] != opSecure
	}
	return unit[1]>>4 != 0
}

// pump moves units between the cores until neither has one.
func (g *secRig) pump() {
	g.t.Helper()
	buf := make([]byte, 70000)
	for i := 0; i < 20000; i++ {
		moved := false
		for side := 0; side < 2; side++ {
			n, err := g.c[side].PollSend(buf, g.now)
			g.must(err)
			if n == 0 {
				continue
			}
			moved = true
			u := append([]byte(nil), buf[:n]...)
			if g.req[side] && plainLeak(u) {
				g.t.Errorf("side %d sent a plain unit that is not of the handshake: %x", side, u)
			}
			g.sent[side] = append(g.sent[side], u)
			units := [][]byte{u}
			if g.mut != nil {
				units = g.mut(side, u)
			}
			for _, x := range units {
				g.wired[1-side]++
				g.must(g.c[1-side].Receive(x, g.now))
			}
		}
		if !moved {
			return
		}
	}
	g.t.Fatal("pump does not end")
}

// advance moves the clock, runs the timers and the wire.
func (g *secRig) advance(ms uint64) {
	g.t.Helper()
	g.now += ms
	for _, c := range g.c {
		g.must(c.Tick(g.now))
	}
	g.pump()
}

// refused returns the status of the SECURITY_REFUSED events of a side.
func (g *secRig) refused(side int) []int32 {
	var out []int32
	for _, e := range g.r[side].events {
		if e.Code == EventSecurityRefused {
			out = append(out, e.Arg)
		}
	}
	return out
}

func (g *secRig) count(side int, c Counter) uint32 { return g.c[side].Counter(c) }

// opened says whether a side was ever OPEN.
func (g *secRig) opened(side int) bool { return g.c[side].Counter(SessionsOpened) > 0 }

// isSecure says whether a unit is a DATA packet of a SECURE message.
func isSecure(u []byte) bool { return u[0]>>4&3 == 1 && u[1] == opSecure }

// dropSecure is a wire that loses every SECURE message.
func dropSecure(_ int, u []byte) [][]byte {
	if isSecure(u) {
		return nil
	}
	return [][]byte{u}
}
