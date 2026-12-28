package core

import (
	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// phase is the state of the acknowledged message in flight (spec.md 14.2).
type phase uint8

const (
	phSending  phase = iota // packets are still to be taken
	phWaiting               // all taken; the final ACK is awaited
	phBusyWait              // BUSY came: a resend is due
)

const (
	busyFirstMs = 100
	busyCapMs   = 3200
	maxSends    = 9
)

// ackSender is the sender of the acknowledged messages of one channel and
// direction: window 1, so at most one message m is in flight (section 6.1).
type ackSender struct {
	m                                *txMsg
	nextSeq, seq                     uint8
	phase                            phase
	ackedOffset, nextOffset, sentEnd int
	retries, sends, packetSize       int
	timeout                          uint64
	fragmented, repeating            bool
	outst                            []uint16 // end offsets of the fragments outstanding
	retransmitAt, resendAt           uint64
}

func (a *ackSender) restart(seq uint8, first uint64) {
	a.seq, a.phase, a.ackedOffset, a.nextOffset, a.sentEnd = seq, phSending, 0, 0, -1
	a.retries, a.timeout, a.packetSize = 0, first, 0
	a.fragmented, a.repeating = false, false
	a.outst = a.outst[:0]
}

func (c *Core) acceptAcked(ch int, m *txMsg) {
	a := &c.ch.ack[ch]
	a.m, a.sends = m, 1
	a.restart(a.nextSeq, c.lim.ackInitial(c.bothReliable()))
	a.nextSeq++
}

// ackReady: a packet of the message in flight may be taken now (section 6.1).
func (c *Core) ackReady(ch int) bool {
	a := &c.ch.ack[ch]
	return a.m != nil && a.phase == phSending && (c.bothReliable() || len(a.outst) < c.s.peer.fragWindow)
}

// takeAcked builds the next packet of the message in flight into c.pkt.
func (c *Core) takeAcked(ch int, now uint64) bool {
	a := &c.ch.ack[ch]
	if a.packetSize == 0 {
		a.packetSize = c.packetSize()
		c.beforeFirst(a.m, now)
		c.secTaken(a.m)
	}
	first, retry := a.sentEnd < 0, a.repeating
	end, frag := c.cut(a.m, a.seq, a.nextOffset, c.cutSize(a.m, a.packetSize))
	if retry {
		c.ctr[Retransmits]++
	}
	if c.tr.t != nil && (first || retry) {
		c.traceTaken(a, retry)
	}
	a.repeating = a.repeating && end < a.sentEnd
	a.nextOffset, a.sentEnd = end, max(a.sentEnd, end)
	a.fragmented = a.fragmented || frag
	if !c.bothReliable() {
		a.outst = append(a.outst, uint16(end))
	}
	if end >= len(a.m.payload) {
		a.phase = phWaiting
	}
	a.retransmitAt = plus(now, a.timeout)
	return true
}

// traceTaken emits FIRST_OUT for the first packet of the message in flight and
// RETX for a packet taken again after a timer (the number of the retry) or
// after a BUSY (the number of the resend).
func (c *Core) traceTaken(a *ackSender, retry bool) {
	code, aux := trace.FirstOut, 0
	if retry || a.sends > 1 {
		code, aux = trace.Retx, a.sends-1
		if retry {
			aux = a.retries
		}
		a.m.retx++
	}
	c.traceSent(code, a.m, a.seq, 0, c.cutBody, aux)
}

// rearm restarts the retransmission timer after a progress ACK.
func (c *Core) rearm(ch int, now uint64) {
	if a := &c.ch.ack[ch]; a.m != nil {
		a.retransmitAt = plus(now, a.timeout)
	}
}

// ackTimeout is the retransmission timer of a channel (section 6.4).
func (c *Core) ackTimeout(ch int) {
	a := &c.ch.ack[ch]
	a.retransmitAt = never
	if a.m == nil {
		return
	}
	both := c.bothReliable()
	if a.retries >= c.lim.ackRetries(both) {
		c.lose(LostRetries)
		return
	}
	a.retries++
	a.timeout = min(a.timeout*2, c.lim.ackCap(both))
	a.nextOffset, a.repeating, a.phase = a.ackedOffset, true, phSending
	a.outst = a.outst[:0]
}

// busyResend sends the message again as a new one (section 6.6).
func (c *Core) busyResend(ch int) {
	a := &c.ch.ack[ch]
	a.resendAt = never
	if a.m != nil {
		a.restart(a.nextSeq, c.lim.ackInitial(c.bothReliable()))
		a.sends++
		a.nextSeq++
	}
}

// waitForResend puts the message in BusyWait after a BUSY ACK.
func (c *Core) waitForResend(ch int, now uint64) {
	a := &c.ch.ack[ch]
	a.retransmitAt, a.phase = never, phBusyWait
	a.outst = a.outst[:0]
	a.resendAt = plus(now, min(uint64(busyFirstMs)<<(a.sends-1), busyCapMs))
}

// finishFlight ends the message in flight with an outcome and offers the
// position to a message that waits for it.
func (c *Core) finishFlight(ch, outcome int) {
	a := &c.ch.ack[ch]
	m := a.m
	a.m, a.retransmitAt, a.resendAt = nil, never, never
	if m == nil {
		return
	}
	m.release()
	c.finished(m, outcome)
	if a.m == nil {
		c.offerPosition(ch)
	}
	c.freed()
}

// isUntaken: no packet of m was taken, or m waits for a BUSY resend (it holds no seq).
func (c *Core) isUntaken(m *txMsg) bool {
	a := &c.ch.ack[m.channel]
	return a.m == m && (a.phase == phBusyWait || a.sentEnd < 0)
}

// dropUntaken removes a message of which no packet was taken and gives its
// seq back (section 5.2); the callers have checked [Core.isUntaken].
func (c *Core) dropUntaken(m *txMsg) {
	ch := int(m.channel)
	a := &c.ch.ack[ch]
	if a.phase != phBusyWait {
		a.nextSeq = a.seq
	}
	a.m, a.retransmitAt, a.resendAt = nil, never, never
	m.release()
	c.offerPosition(ch)
	c.freed()
}

// endSender ends the message in flight because the session is lost.
func (c *Core) endSender(ch int) {
	a := &c.ch.ack[ch]
	m := a.m
	a.m, a.nextSeq, a.retransmitAt, a.resendAt = nil, 0, never, never
	if m != nil {
		c.finished(m, outcomeLost)
	}
}

func (a *ackSender) keptSize() int {
	if a.m != nil && a.phase != phBusyWait {
		return a.packetSize
	}
	return 0
}
