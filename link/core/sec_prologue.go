package core

import (
	"encoding/binary"

	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// helloCaps is the capabilities byte of every HELLO of this side: RELIABLE,
// SECURE (this side is required) and the stream window (spec.md section 3.4).
func (c *Core) helloCaps() uint8 {
	caps := uint8(c.lim.streamWindow << 4)
	if c.bind.reliable {
		caps |= 1
	}
	if c.sec.required {
		caps |= 2
	}
	return caps
}

// helloBytes is bytes 1 and 10 to 17 of a HELLO: versions, max_packet,
// max_message, frag_window, capabilities and names_count, the bytes that are
// the same in every HELLO of one nonce and that the handshake binds in (spec.md
// sections 3.4 and 10.3).
func helloBytes(versions uint8, maxPacket, maxMessage uint16, frag, caps uint8, names uint16) [helloFixed]byte {
	var b [helloFixed]byte
	b[0] = versions
	binary.LittleEndian.PutUint16(b[1:], maxPacket)
	binary.LittleEndian.PutUint16(b[3:], maxMessage)
	b[5], b[6] = frag, caps
	binary.LittleEndian.PutUint16(b[7:], names)
	return b
}

// ownHelloBytes is the half of the prologue of this side's own HELLO.
func (c *Core) ownHelloBytes() [helloFixed]byte {
	return helloBytes(ownVersion<<4|ownVersion, uint16(c.lim.maxPacket), uint16(c.lim.maxMessage),
		uint8(c.lim.fragWindow), c.helloCaps(), uint16(c.cfg.NamesCount))
}

// notePeerHello keeps the peer's half of the prologue and its SECURE bit from
// the HELLO that took this side to ESTABLISHED (spec.md section 10.3).
func (s *secState) notePeerHello(h *wire.Hello) {
	s.peerFixed = helloBytes(h.Versions, h.MaxPacket, h.MaxMessage, h.FragWindow, h.Capabilities, h.NamesCount)
	s.peerSecure = h.Capabilities&2 != 0
}

// prologue writes the 36 bytes of the prologue (spec.md section 10.3): the
// ASCII "tpp.link", the suite and the key_id, then the initiator's nonce and
// HELLO bytes, then the responder's.
func (c *Core) prologue(dst *[prologueLen]byte, suite, keyID uint8) {
	s := &c.sec
	copy(dst[:8], "tpp.link")
	dst[8], dst[9] = suite, keyID
	initN, respN, initH, respH := c.s.myNonce, c.s.peerNonce, &s.ownFixed, &s.peerFixed
	if !s.initiator {
		initN, respN, initH, respH = respN, initN, respH, initH
	}
	binary.LittleEndian.PutUint32(dst[10:], initN)
	copy(dst[14:], initH[:])
	binary.LittleEndian.PutUint32(dst[23:], respN)
	copy(dst[27:], respH[:])
}
