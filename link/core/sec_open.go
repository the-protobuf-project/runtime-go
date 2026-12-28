package core

import (
	"encoding/binary"

	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// sealedRx runs the checks of spec.md section 3.7 on a SEALED packet at a
// required side, after steps 1 to 4 of section 3.5 (the type, the CRC and the
// size, all on the outer packet). The first failure decides; apart from the
// HELLO of a side in state HELLO none of the drops is answered, and none
// touches sequence state.
func (c *Core) sealedRx(pkt []byte) {
	s := &c.sec
	switch {
	case pkt[0]&0x0F != 0:
		c.drop(DropReservedFlag)
	case c.s.state == StateClosed:
		c.drop(DropNotEstablished)
	case c.s.state == StateHello:
		c.drop(DropNotEstablished)
		c.hello.sendStray(c.rxNow)
	case !s.keyed:
		c.drop(DropNoKeys)
	case len(pkt) < minSealedLen:
		c.drop(DropTruncated)
	default:
		c.openSealed(pkt)
	}
}

// openSealed is checks 5 to 9: the replay window, the tag, the mark, the inner
// type and the inner packet, which is processed as if it had arrived plain from
// step 5 of section 3.5 on.
func (c *Core) openSealed(pkt []byte) {
	s := &c.sec
	ctr := binary.LittleEndian.Uint32(pkt[1:])
	if !s.win.fresh(ctr) {
		c.drop(DropReplay)
		return
	}
	inner, ok, err := s.cfg.Crypto.Open(s.openBuf[:0], &s.recvKey, nonceOf(ctr), nil, pkt[5:])
	if err != nil || !ok {
		c.drop(DropAuth)
		return
	}
	s.win.mark(ctr)
	if t := wire.Type(inner[0] >> 4 & 3); inner[0]>>6 != 0 || (t != wire.TypeData && t != wire.TypeAck) {
		c.drop(DropBadType)
		return
	}
	p, d := wire.Parse(inner)
	if d != 0 {
		c.drop(Counter(d - 1))
		return
	}
	c.rxSealed = true
	c.byState(&p)
	c.rxSealed = false
}

// plainDropped is the PLAIN rule of spec.md section 3.7, applied before
// sections 5.1 and 6.3 to a plain DATA or ACK packet that a required side meets
// in ESTABLISHED or OPEN. It counts the drop and says whether it applies.
func (c *Core) plainDropped(p *wire.Packet) bool {
	s := &c.sec
	if !s.required || c.rxSealed || (p.Type != wire.TypeData && p.Type != wire.TypeAck) {
		return false
	}
	var allowed bool
	switch {
	case p.Type == wire.TypeAck && p.Ack.Channel == 0 && s.keyed:
		m := c.ch.ack[0].m
		allowed = m != nil && m.owner == ownSecure && m.kind == opSecure && c.ch.ack[0].seq == p.Ack.Seq
	case p.Type == wire.TypeAck:
		allowed = p.Ack.Channel == 0
	case p.Data.Channel == 0 && p.Data.Kind == opSecure && s.keyed:
		allowed = p.Data.AckReq && p.Data.Seq == c.ch.rx[0].expected-1
	default:
		allowed = p.Data.Channel == 0 && p.Data.Kind == opSecure
	}
	if !allowed {
		c.drop(DropPlain)
	}
	return !allowed
}

// secureSlot says whether the channel 0 slot holds a SECURE message of this
// seq: its progress ACK is plain (spec.md section 3.7).
func (c *Core) secureSlot(seq uint8) bool {
	s := c.matchSlot(0, true, seq)
	return s != nil && s.kind == opSecure
}
