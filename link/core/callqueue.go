package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// waitingForPosition: a message built from an entry waits for the channel.
func (c *Core) waitingForPosition(ch int) bool {
	for _, i := range c.calls.cancelQ {
		if c.calls.issued[i].channel == ch {
			return true
		}
	}
	for i := range c.calls.issued {
		if e := &c.calls.issued[i]; e.isOpen() && e.channel == ch && (e.stream.endWait || e.stream.grantWait) {
			return true
		}
	}
	for i := range c.calls.served {
		if e := &c.calls.served[i]; e.state == ssHandling && e.channel == ch && e.stream.grantWait {
			return true
		}
	}
	return false
}

// nextForPosition returns the message that takes a free position: a CANCEL,
// then the grants, then an END (spec.md section 5.5).
func (c *Core) nextForPosition(ch int) *txMsg {
	for q, i := range c.calls.cancelQ {
		if e := &c.calls.issued[i]; e.channel == ch {
			c.calls.cancelQ = append(c.calls.cancelQ[:q], c.calls.cancelQ[q+1:]...)
			return e.cancel
		}
	}
	for i := range c.calls.issued {
		if e := &c.calls.issued[i]; e.isOpen() && e.channel == ch && e.stream.grantWait {
			e.stream.grantWait = false
			return c.builtOut(e, i, wire.KindRGrant, ownRGrant)
		}
	}
	for i := range c.calls.served {
		if e := &c.calls.served[i]; e.state == ssHandling && e.channel == ch && e.stream.grantWait {
			e.stream.grantWait = false
			m := &e.outMsg
			*m = txMsg{channel: uint8(ch), kind: wire.KindGrant, acked: true, hasHdr: true,
				hdr: wire.Header{CallID: e.callID}, owner: ownGrant, ref: i}
			e.stream.out = m
			return m
		}
	}
	for i := range c.calls.issued {
		if e := &c.calls.issued[i]; e.isOpen() && e.channel == ch && e.stream.endWait {
			e.stream.endWait = false
			return c.builtOut(e, i, wire.KindEnd, ownEnd)
		}
	}
	return nil
}

// builtOut builds the END or RGRANT of an issued entry.
func (c *Core) builtOut(e *issuedEntry, i int, kind uint8, o owner) *txMsg {
	m := &e.outMsg
	*m = txMsg{channel: uint8(e.channel), kind: kind, acked: true, hasHdr: true,
		hdr: wire.Header{CallID: e.callID}, owner: o, ref: i}
	e.stream.out = m
	return m
}
