package core

// cutSize is the size of the packet that a message is cut to, given the size
// kept for it (the outer packet, spec.md section 4.2): 21 bytes less when it
// travels sealed. A SECURE message travels plain and uses the size itself.
func (c *Core) cutSize(m *txMsg, size int) int {
	if c.sec.required && (m.channel != 0 || m.kind != opSecure) {
		return size - sealOverhead
	}
	return size
}

// secOut is the last step of taking a packet at a required side (spec.md
// section 3.7): the handshake packets stay plain, every other packet is sealed
// with the next counter. It returns false when no packet is to be sent: a side
// that holds no key sends nothing else, and the session is lost, with the cause
// SECURITY, when the counter is used up or the seal fails. closing is a CLOSE
// taken after a local close: it uses the send key that the close kept.
func (c *Core) secOut(closing bool) bool {
	s := &c.sec
	if !closing && c.plainOut() {
		return true
	}
	if closing {
		defer s.dropClose()
	}
	if !s.haveSend {
		return false
	}
	if s.sendCtr == ctrLast {
		c.secLost(closing)
		return false
	}
	ctr := s.sendCtr
	out, err := s.cfg.Crypto.Seal(ctrBytes(append(s.sealBuf[:0], 0x30), ctr), &s.sendKey, nonceOf(ctr), nil, c.pkt)
	if err != nil {
		c.secLost(closing)
		return false
	}
	s.sendCtr++
	c.pkt = append(c.pkt[:0], out...)
	return true
}

// secLost loses the session because no packet can be sealed. A CLOSE is not
// worth it: the session is already closed.
func (c *Core) secLost(closing bool) {
	if !closing {
		c.lose(LostSecurity)
	}
}

// plainOut says whether the packet in c.pkt is one of the handshake: a SECURE
// message or an ACK of one (spec.md section 3.7). A HELLO never gets here.
func (c *Core) plainOut() bool {
	switch p := c.pkt; {
	case len(p) < 2:
		return false
	case p[0]>>4&3 == 1:
		return p[1] == opSecure // channel 0, kind 3
	case p[0]>>4&3 == 2:
		return c.sec.ackPlain
	}
	return false
}
