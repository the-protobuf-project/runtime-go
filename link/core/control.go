package core

import (
	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// The control opcodes of channel 0 (spec.md section 8.5).
const (
	opSetup  = 0
	opPing   = 1
	opClose  = 2
	opSecure = 3 // a SECURE message of the handshake; a required side only (spec.md section 10.3)
	maxPing  = 8
)

func isRefusal(status int) bool {
	return status == ackTooLarge || status == ackUnsupported || status == ackMalformed
}

// opcodeStatus is admission step 4 on channel 0: an unknown opcode or a second SETUP.
func (c *Core) opcodeStatus(op uint8) int {
	if (op > opClose && (op != opSecure || !c.sec.required)) || (op == opSetup && c.ch.setupDone) {
		return ackUnsupported
	}
	return ackOK
}

// completeControl runs the opcode's own check at completion.
func (c *Core) completeControl(op uint8, payload []byte) int {
	switch op {
	case opSetup:
		status, info := parseSetup(payload)
		if status == ackOK {
			c.ch.setupRecv = true
			c.applyAgreement(&info)
			c.openIfReady()
		}
		return status
	case opPing:
		if len(payload) > maxPing {
			return ackMalformed
		}
		return ackOK
	case opClose:
		c.lose(LostCloseReceived)
		return ackOK
	case opSecure:
		return c.secDeliver(payload)
	}
	return ackUnsupported
}

// setupAnswered notes the answer to the peer's SETUP: the first OK or refusal counts.
func (c *Core) setupAnswered(status int) {
	if !c.ch.setupDone && (status == ackOK || isRefusal(status)) {
		c.ch.setupDone = true
		if isRefusal(status) {
			c.setupRefused(status)
		}
	}
}

func (c *Core) openIfReady() {
	if c.ch.setupRecv && c.ch.setupAckd {
		c.open(c.s.agreedNames)
	}
}

// queueSetup queues this side's SETUP on entering ESTABLISHED.
func (c *Core) queueSetup() {
	m := &c.ch.ctl
	*m = txMsg{buf: m.buf, kind: opSetup, acked: true, owner: ownSetup}
	m.payload = c.buildSetup()
	c.accept(m)
}

// ping implements Ping: an acknowledged message of channel 0.
func (c *Core) ping() error {
	if !c.s.isOpenSession() || (c.sec.required && !c.sec.keyed) {
		return ErrNotOpen
	}
	if c.ch.ack[0].m != nil {
		c.blocked()
		return ErrWouldBlock
	}
	m := &c.ch.ctl
	*m = txMsg{buf: m.buf, kind: opPing, acked: true, owner: ownPing, payload: m.buf[:0]}
	c.accept(m)
	return nil
}

// ownerFinished is the end of a message of channel 0 or of a publish.
func (c *Core) controlFinished(m *txMsg, outcome int) {
	switch m.owner {
	case ownSetup:
		switch {
		case outcome == ackOK:
			c.ch.setupAckd = true
			c.openIfReady()
		case isRefusal(outcome):
			c.setupRefused(outcome)
		}
	case ownSecure:
		c.secFinished(outcome)
	case ownPing:
		c.rep.result(Completion{Status: completionStatus(outcome)})
	case ownPublish:
		if c.tr.t != nil {
			c.traceSent(trace.Done, m, 0, int(completionStatus(outcome)), 0, m.retx)
		}
		c.rep.result(Completion{Channel: int(m.channel), Status: completionStatus(outcome)})
	}
}
