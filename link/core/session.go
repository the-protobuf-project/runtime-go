package core

import "github.com/the-protobuf-project/runtime-go/link/trace"

// peerSizes are the sizes of the peer's last valid HELLO (section 8.1).
type peerSizes struct {
	maxPacket, maxMessage, fragWindow int
	namesCount, streamWindow          int
	reliable                          bool
}

// session is the state of section 8.1 and the agreement of section 9.
type session struct {
	state                          State
	myNonce, peerNonce, incompNone uint32
	version                        int
	peer                           peerSizes
	agreedNames                    int
	schemasEqual                   bool
	txCodec, rxCodec               int
}

func (s *session) isOpenSession() bool { return s.state == StateEstablished || s.state == StateOpen }

func (s *session) clearAgreement() {
	s.version, s.agreedNames, s.schemasEqual = 0, 0, false
	s.peer = peerSizes{}
	s.txCodec, s.rxCodec = -1, -1
}

// distinctNonce picks a nonce that is not 0, nor the previous own one, nor the
// peer's (section 8.1).
func distinctNonce(candidate, previous, peer uint32) uint32 {
	taken := func(v uint32) bool { return v == 0 || v == previous || v == peer }
	v := candidate
	if taken(v) {
		v = previous + 1
	}
	for taken(v) {
		v++
	}
	return v
}

func (c *Core) freshNonce() uint32 {
	return distinctNonce(c.nonces(), c.s.myNonce, c.s.peerNonce)
}

// up starts the handshake from CLOSED.
func (c *Core) up(nonce uint32) {
	if c.s.state != StateClosed {
		return
	}
	c.discardClose()
	c.s.myNonce = nonce
	c.bind.lastFrame = never
	c.enterHello()
}

// down loses the session because the transport went down.
func (c *Core) down() {
	c.discardClose()
	switch c.s.state {
	case StateClosed:
	case StateHello:
		c.endSession(StateClosed, 0)
	default:
		c.endSession(StateClosed, LostTransportDown)
	}
}

// closeLocal closes the session on the application's word (section 8.5).
func (c *Core) closeLocal(reason int) {
	existed := c.s.isOpenSession()
	c.sec.keepSend = existed // the CLOSE is sealed with the send key (spec.md section 8.5)
	if c.s.state != StateClosed {
		c.endSession(StateClosed, 0)
	}
	if existed {
		c.queueClose(reason)
	}
}

// establish enters ESTABLISHED: the peer echoed my nonce (section 8.2 step 3).
func (c *Core) establish(now uint64) {
	c.s.state = StateEstablished
	c.hello.stopRepeat()
	c.hello.pending = true
	c.setupAt = plus(now, c.lim.setupMs)
	if c.sec.required {
		c.secEstablished()
		return
	}
	c.queueSetup()
}

// lose loses the session and starts again at HELLO (section 8.7).
func (c *Core) lose(cause LostCause) {
	if c.s.isOpenSession() {
		c.endSession(StateHello, cause)
	}
}

// open enters OPEN once both SETUPs are done (section 8.6).
func (c *Core) open(agreed int) {
	if c.s.state == StateEstablished {
		c.s.state = StateOpen
		c.setupAt = never
		c.ctr[SessionsOpened]++
		c.traceSession(trace.SessionOpen, agreed)
		c.rep.event(EventOpen, int32(agreed), 0)
	}
}

// setupRefused reports a refused SETUP and stops the setup timeout.
func (c *Core) setupRefused(status int) {
	c.setupAt = never
	c.rep.event(EventNotOpen, int32(status), 0)
}

func (c *Core) enterHello() {
	c.s.state = StateHello
	c.s.peerNonce, c.s.incompNone = 0, 0
	c.hello.enter()
}

// endSession leaves the session for state next; cause 0 reports nothing.
func (c *Core) endSession(next State, cause LostCause) {
	existed := c.s.isOpenSession()
	c.freeze() // the events of this loss carry the nonces of the session that ends
	var fresh uint32
	if next == StateHello {
		fresh = c.freshNonce()
	}
	c.setupAt = never
	c.sec.reset()
	c.s.clearAgreement()
	if next == StateHello {
		c.s.myNonce = fresh
		c.enterHello()
	} else {
		c.s.state = next
		c.hello.clear()
	}
	if existed {
		c.ctr[SessionsLost]++
		c.rep.hold()
		c.sessionEnded()
		c.rep.release()
		if cause != 0 {
			c.traceSession(trace.SessionLost, int(cause))
			c.rep.event(EventLost, int32(cause), 0)
		}
	}
	c.thaw()
}
