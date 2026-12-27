package core

import (
	"bytes"
	"testing"
)

// FuzzSealedReceive feeds any bytes to a keyed required side that waits for one
// SEALED packet. Nothing may panic, and no message may come out of anything but
// the packet itself; the packet itself, delivered twice, comes out once.
func FuzzSealedReceive(f *testing.F) {
	f.Add([]byte{0x30, 0, 0, 0, 0, 1, 2, 3})
	f.Add(append([]byte{0x30, 0, 0, 0, 0}, make([]byte, 40)...))
	f.Add([]byte{0x12, 0, 1, 2, 3})
	f.Add([]byte{0x20, 0, 5})
	f.Add([]byte{0x00, 0x11})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 {
			return
		}
		g := openPair(t)
		var held [][]byte
		g.holdWire(0, &held)
		g.publish(0, 1, "payload")
		g.pump()
		orig := held[0]
		before := g.c[1].sec.win
		_ = g.c[1].Receive(append([]byte(nil), data...), g.now)
		if !bytes.Equal(data, orig) && len(g.r[1].messages) != 0 {
			t.Fatalf("a message came out of %x", data)
		}
		if g.c[1].sec.win != before && !bytes.Equal(data[:1], []byte{0x30}) {
			t.Fatalf("a packet that is not SEALED moved the replay window: %x", data)
		}
		if g.c[1].State() == StateOpen {
			_ = g.c[1].Receive(append([]byte(nil), orig...), g.now)
			_ = g.c[1].Receive(append([]byte(nil), orig...), g.now)
			if len(g.r[1].messages) > 1 {
				t.Fatal("a SEALED packet came out twice")
			}
		}
	})
}
