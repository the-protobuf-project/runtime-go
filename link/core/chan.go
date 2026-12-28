package core

import (
	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// chanLayer is the state of every channel: senders, receivers, slots and the
// control channel (spec.md sections 5 and 6, 8.5).
type chanLayer struct {
	ack      []ackSender
	be       []beSender
	rx       []rxState
	absentCh int // channel of the pending UNSUPPORTED answer, or -1
	absentSq uint8
	slots    []rxSlot // the pool, then the slot of channel 0
	tx       []txMsg  // the transmit slots
	ctl      txMsg    // the transmit buffer of channel 0

	canFlag, canOwed bool
	canHolds         int

	setupRecv, setupAckd, setupDone bool
	closeQueued                     bool
	closeReason, closeSeq           uint8
}

func (c *Core) initChannels() {
	l, n := &c.lim, c.lim.channels
	ch := &c.ch
	ch.ack, ch.be, ch.rx = make([]ackSender, n), make([]beSender, n), make([]rxState, n)
	for i := range ch.ack {
		ch.ack[i].outst = make([]uint16, 0, 256)
		ch.ack[i].retransmitAt, ch.ack[i].resendAt = never, never
	}
	ch.slots = make([]rxSlot, l.rxSlots+1)
	for i := range ch.slots {
		size := l.maxMessage
		if i == l.rxSlots {
			size = controlLimit
		}
		ch.slots[i] = rxSlot{buf: make([]byte, size), deadline: never}
	}
	ch.tx = make([]txMsg, l.txSlots)
	for i := range ch.tx {
		ch.tx[i].buf = make([]byte, l.maxMessage)
	}
	ch.ctl.buf = make([]byte, controlLimit)
	ch.absentCh = -1
}

// sessionEnded clears every table of the channel layer; the callbacks it
// causes are held by the caller (spec.md section 8.7).
func (c *Core) sessionEnded() {
	ch := &c.ch
	ch.canFlag, ch.canOwed = false, false
	for i := range ch.tx {
		ch.tx[i].inUse = false
	}
	c.clearSlots()
	for i := range ch.rx {
		ch.rx[i] = rxState{}
	}
	ch.absentCh = -1
	ch.setupRecv, ch.setupAckd, ch.setupDone = false, false, false
	c.callsEnded()
	for i := range ch.be {
		ch.be[i].end()
	}
	for i := range ch.ack {
		c.endSender(i)
	}
}

// positionTaken: a message holds the in-flight position of the channel, or one
// that is built from a call entry waits for it (section 6.7).
func (c *Core) positionTaken(channel int) bool {
	return c.ch.ack[channel].m != nil || c.waitingForPosition(channel)
}

// offerPosition hands a free position to a message that waits for it.
func (c *Core) offerPosition(channel int) {
	if c.ch.ack[channel].m == nil {
		if m := c.nextForPosition(channel); m != nil {
			c.accept(m)
		}
	}
}

// accept queues a message on its channel.
func (c *Core) accept(m *txMsg) {
	if c.tr.t != nil && m.kind != wire.KindCancel && m.kind != wire.KindReply {
		c.traceSent(trace.Start, m, 0, 0, len(m.payload), m.hdr.DeadlineMs)
	}
	if m.acked {
		c.acceptAcked(int(m.channel), m)
	} else {
		c.ch.be[m.channel].accept(m)
	}
}

// largestKept is the largest packet size kept for a message that is in use.
func (c *Core) largestKept() int {
	best := 0
	for i := range c.ch.ack {
		best = max(best, c.ch.ack[i].keptSize(), c.ch.be[i].keptSize())
	}
	return best
}

// takeData returns the next packet of the lowest channel that has one.
func (c *Core) takeData(now uint64) bool {
	for i := range c.ch.ack {
		ready := c.ackReady(i)
		switch {
		case ready && c.ch.ack[i].repeating:
			return c.takeAcked(i, now)
		case c.ch.be[i].head != nil:
			return c.takeBE(i)
		case ready:
			return c.takeAcked(i, now)
		}
	}
	return false
}
