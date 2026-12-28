package core

import (
	"encoding/binary"

	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// poll returns the next unit into out, or 0 (spec.md section 5.5): a queued
// CLOSE, a pending HELLO, then ACKs and DATA of an open session.
func (c *Core) poll(out []byte, now uint64) int {
	c.pkt = c.pkt[:0]
	hello, closing := false, false
	c.sec.ackPlain = false
	switch {
	case c.takeClose():
		closing = true
	case c.takeHello(now):
		hello = true
	case c.s.isOpenSession() && (c.takeAck() || c.takeData(now)):
	default:
		return 0
	}
	if c.sec.required && !hello && !c.secOut(closing) {
		return 0 // nothing leaves plain: a side with no key sends no other packet (spec.md section 3.7)
	}
	if len(c.pkt) > c.bind.usable() {
		return 0 // does not fit the unit: taken and lost, as the Kotlin core does
	}
	if c.bind.crc {
		var prefix [8]byte
		if hello {
			prefix = wire.Prefix(0, 0)
		} else {
			prefix = wire.Prefix(c.s.myNonce, c.s.peerNonce)
		}
		c.pkt = binary.LittleEndian.AppendUint32(c.pkt, wire.CRC32(prefix, c.pkt))
	}
	c.ctr[PacketsOut]++
	if c.tr.wants(trace.Packets) {
		c.tracePktOut()
	}
	if !c.bind.framed {
		return copy(out, c.pkt)
	}
	framed := wire.AppendFrame(out[:0], c.pkt, c.bind.takeFrame(now))
	if len(framed) > 0 && &framed[0] != &out[0] {
		copy(out, framed)
	}
	return len(framed)
}
