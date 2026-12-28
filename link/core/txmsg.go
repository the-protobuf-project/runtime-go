package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// owner says who is told when a message ends (the Kotlin TxOwner).
type owner uint8

const (
	ownNone    owner = iota // best effort: nobody
	ownPublish              // an acknowledged publish: a completion
	ownSetup                // SETUP: opens the session
	ownPing                 // PING: a completion
	ownRequest              // the REQUEST of an issued call
	ownReply                // the REPLY of a served call
	ownItem                 // an ITEM of an issued call
	ownRItem                // an RITEM of a served call
	ownEnd                  // the END of an issued call
	ownGrant                // a GRANT of a served call
	ownRGrant               // an RGRANT of an issued call
	ownCancel               // the CANCEL of an issued call
	ownSecure               // a SECURE message of the handshake (spec.md section 10.3)
)

// txMsg is a message accepted for sending: it lives in a transmit slot, in the
// buffer of channel 0, or inside a call entry (the messages built from an
// entry need no slot).
type txMsg struct {
	channel, kind uint8
	acked, hasHdr bool
	hdr           wire.Header
	payload       []byte
	buf           []byte // storage of payload, for a message in a slot
	owner         owner
	ref           int  // index of the call entry of a call owner
	pooled        bool // counts against the transmit slots
	inUse         bool
	next          *txMsg // queue of a best-effort channel
	beSeq         uint8
	beOffset      int
	bePacket      int
	retx          int // packets taken again, for the tracing (DONE)
}

// takeTx takes a free transmit slot, or nil.
func (c *Core) takeTx() *txMsg {
	for i := range c.ch.tx {
		if m := &c.ch.tx[i]; !m.inUse {
			*m = txMsg{buf: m.buf, inUse: true, pooled: true}
			return m
		}
	}
	return nil
}

func (c *Core) hasFreeTx() bool {
	for i := range c.ch.tx {
		if !c.ch.tx[i].inUse {
			return true
		}
	}
	return false
}

// release gives a message's transmit slot back; the contents stay readable.
func (m *txMsg) release() {
	if m.pooled {
		m.inUse = false
	}
}

// load copies payload into the slot's buffer.
func (m *txMsg) load(payload []byte) {
	m.payload = m.buf[:0]
	m.payload = append(m.payload, payload...)
}

// canSend: the flag of spec.md section 6.7.
func (c *Core) blocked() {
	c.ch.canFlag = true
	c.ctr[WouldBlock]++
}

// freed reports CAN_SEND once when something was freed after a WOULD_BLOCK.
func (c *Core) freed() {
	switch {
	case c.ch.canHolds > 0:
		c.ch.canOwed = c.ch.canOwed || c.ch.canFlag
	case c.ch.canFlag:
		c.ch.canFlag = false
		c.rep.event(EventCanSend, 0, 0)
	}
}

// holdCan defers CAN_SEND until the matching releaseCan.
func (c *Core) holdCan() { c.ch.canHolds++ }

func (c *Core) releaseCan() {
	c.ch.canHolds--
	if c.ch.canHolds == 0 && c.ch.canOwed {
		c.ch.canOwed = false
		c.freed()
	}
}

// bothReliable: this side and the peer are RELIABLE: no progress ACKs.
func (c *Core) bothReliable() bool { return c.bind.reliable && c.s.peer.reliable }

// packetSize is the size of the packets of a message started now (section 4.2).
func (c *Core) packetSize() int { return min(c.bind.usable(), c.s.peer.maxPacket) }
