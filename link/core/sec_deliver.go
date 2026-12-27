package core

import "errors"

// secDeliver runs the checks of spec.md section 10.3 on a SECURE message that
// arrived complete, and returns the final status. A message that this side does
// not expect is answered UNSUPPORTED and is not processed; that answer is no
// refusal. Every answer of a check is a refusal (spec.md section 8.6).
func (c *Core) secDeliver(p []byte) int {
	s := &c.sec
	switch {
	case s.noStart != 0:
		return s.noStart
	case s.refused, s.keyed, s.initiator && !s.taken:
		return ackUnsupported
	}
	status := c.secChecks(p)
	if status != ackOK {
		c.secRefuse(status)
	}
	return status
}

// secChecks is the order of the checks of 10.3 step 2 (the responder) and step
// 3 (the initiator, with suite and key_id the ones of its message 1).
func (c *Core) secChecks(p []byte) int {
	s := &c.sec
	if len(p) < 2 {
		return ackMalformed
	}
	suite, keyID := p[0], p[1]
	if suite != secSuite {
		return ackUnsupported
	}
	var key [keyLen]byte
	if s.initiator {
		if keyID != s.keyID {
			return ackUnknownID
		}
	} else {
		s.keyID = keyID
		if !s.cfg.Keys(keyID, &key) {
			return ackUnknownID
		}
		defer s.cfg.Crypto.Wipe(key[:])
	}
	if len(p) != secMsgLen {
		return ackMalformed
	}
	if s.initiator {
		return c.secRead2(p[2:])
	}
	return c.secRead1(p[2:], &key)
}

// noiseStatus maps a result of the Noise object to the final status: a failed
// read is AUTH, a fault of the crypto interface is UNSUPPORTED (spec.md 10.3).
func noiseStatus(err error) int {
	switch {
	case err == nil:
		return ackOK
	case errors.Is(err, errNoiseAuth):
		return ackAuth
	}
	return ackUnsupported
}

// secRead1 is the responder on message 1: the Noise read, then message 2 and
// Split before it answers, so that a bad value is answered AUTH and no message
// 2 exists (spec.md section 10.3).
func (c *Core) secRead1(msg []byte, key *[keyLen]byte) int {
	s := &c.sec
	var pro [prologueLen]byte
	c.prologue(&pro, secSuite, s.keyID)
	if err := s.hs.begin(s.cfg.Crypto, pro[:], key); err != nil {
		return noiseStatus(err)
	}
	if _, err := s.hs.read1(msg); err != nil {
		return noiseStatus(err)
	}
	body, err := s.hs.write2(make([]byte, 0, secMsgLen), nil)
	if err != nil {
		return noiseStatus(err)
	}
	var first, second [keyLen]byte
	if err := s.hs.finish(&first, &second); err != nil {
		return noiseStatus(err)
	}
	c.secKeyed(&second, &first)
	c.secQueueMessage2(body)
	return ackOK
}

// secRead2 is the initiator on message 2: the Noise read and Split.
func (c *Core) secRead2(msg []byte) int {
	s := &c.sec
	if _, err := s.hs.read2(msg); err != nil {
		return noiseStatus(err)
	}
	var first, second [keyLen]byte
	if err := s.hs.finish(&first, &second); err != nil {
		return noiseStatus(err)
	}
	c.secKeyed(&first, &second)
	c.trySetup()
	return ackOK
}

// secKeyed installs the two keys after Split and starts the counters.
func (c *Core) secKeyed(send, recv *[keyLen]byte) {
	s := &c.sec
	s.sendKey, s.recvKey = *send, *recv
	s.cfg.Crypto.Wipe(send[:])
	s.cfg.Crypto.Wipe(recv[:])
	s.sendCtr, s.haveSend, s.keyed = 0, true, true
	s.win.clear()
}
