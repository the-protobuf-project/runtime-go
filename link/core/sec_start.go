package core

// secEstablished is what a required side does on entering ESTABLISHED instead
// of queueing its SETUP (spec.md sections 8.2 step 3 and 10.3): the hint for a
// peer that is not required, the unit floor, the role, the own key and, for the
// initiator, message 1.
func (c *Core) secEstablished() {
	s := &c.sec
	s.ownFixed = c.ownHelloBytes()
	s.initiator = c.s.myNonce > c.s.peerNonce
	if !s.peerSecure {
		c.rep.event(EventSecurityDiffers, 0, 0)
	}
	if min(c.bind.usable(), c.s.peer.maxPacket) < minProtected {
		c.secNoStart(ackTooLarge)
		return
	}
	if !s.initiator {
		return
	}
	var key [keyLen]byte
	if !s.cfg.Keys(s.cfg.KeyID, &key) {
		c.secNoStart(ackUnknownID)
		return
	}
	err := c.secBuildMessage1(&key)
	s.cfg.Crypto.Wipe(key[:])
	if err != nil {
		c.secNoStart(ackUnsupported)
	}
}

// secNoStart is a side that does not start the handshake: the unit floor, no
// key of its own, or a fault of the crypto interface. It is a refusal, and it
// answers a SECURE message of its peer with the same status (spec.md 10.3).
func (c *Core) secNoStart(status int) {
	c.sec.noStart = status
	c.secRefuse(status)
}

// secBuildMessage1 runs the Noise write of message 1 once and queues it on
// channel 0 as opcode 3 with ACKREQ; a resend is the same bytes (spec.md 10.3).
func (c *Core) secBuildMessage1(key *[keyLen]byte) error {
	s := &c.sec
	var pro [prologueLen]byte
	c.prologue(&pro, secSuite, s.cfg.KeyID)
	if err := s.hs.begin(s.cfg.Crypto, pro[:], key); err != nil {
		s.hs.wipe()
		return err
	}
	m := &c.ch.ctl
	*m = txMsg{buf: m.buf, kind: opSecure, acked: true, owner: ownSecure}
	m.buf[0], m.buf[1] = secSuite, s.cfg.KeyID
	payload, err := s.hs.write1(m.buf[:2], nil)
	m.payload = payload
	if err != nil {
		s.hs.wipe()
		return err
	}
	s.suite, s.keyID = secSuite, s.cfg.KeyID
	c.accept(m)
	return nil
}

// secQueueMessage2 queues message 2, built by the responder, on channel 0.
func (c *Core) secQueueMessage2(body []byte) {
	m := &c.ch.ctl
	*m = txMsg{buf: m.buf, kind: opSecure, acked: true, owner: ownSecure}
	m.payload = append(append(m.buf[:0], secSuite, c.sec.keyID), body...)
	c.accept(m)
}

// secTaken notes that the first packet of the own SECURE message was taken: an
// initiator expects message 2 only after that (spec.md section 10.3).
func (c *Core) secTaken(m *txMsg) {
	if c.sec.required && m.owner == ownSecure {
		c.sec.taken = true
	}
}

// trySetup queues the own SETUP when the side is keyed and its own SECURE
// message has final ACK OK, whichever comes last (spec.md section 10.3).
func (c *Core) trySetup() {
	s := &c.sec
	if s.keyed && s.ownAcked && !s.refused && !s.setupQueued {
		s.setupQueued = true
		c.queueSetup()
	}
}

// secFinished is the end of the own SECURE message: OK, or a final ACK with
// one of the five refusal statuses (spec.md section 8.6). A BUSY that was
// answered nine times, and a lost session, report nothing.
func (c *Core) secFinished(outcome int) {
	switch outcome {
	case ackOK:
		c.sec.ownAcked = true
		c.trySetup()
	case ackUnsupported, ackUnknownID, ackMalformed, ackAuth, ackTooLarge:
		c.secRefuse(outcome)
	}
}

// secRefuse sets secure_refused: the keys are wiped, the application is told
// once in a session, a queued SETUP is dropped, and setup_timeout runs on
// (spec.md section 8.6).
func (c *Core) secRefuse(status int) {
	s := &c.sec
	s.refused = true
	s.wipeKeys()
	if !s.reported {
		s.reported = true
		c.rep.event(EventSecurityRefused, int32(status), 0)
	}
	if m := c.ch.ack[0].m; m != nil && m.owner == ownSetup {
		c.ch.ack[0].m, c.ch.ack[0].retransmitAt, c.ch.ack[0].resendAt = nil, never, never
		m.release()
	}
}
