package core

import (
	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// onAck runs spec.md section 6.3 on an ACK.
func (c *Core) onAck(a *wire.Ack, now uint64) {
	ch := int(a.Channel)
	switch {
	case ch >= c.lim.channels:
		c.drop(DropNoChannel)
	case a.Progress:
		c.onProgressAck(ch, a.Seq, a.Offset, now)
	default:
		c.onFinalAck(ch, a.Seq, int(a.Status), now)
	}
}

func (c *Core) onFinalAck(ch int, seq uint8, status int, now uint64) {
	a := &c.ch.ack[ch]
	switch {
	case a.m == nil || a.seq != seq || a.phase == phBusyWait || a.sentEnd < 0:
		c.drop(DropUnsolicitedAck)
	case status == ackBusy && a.sends < maxSends && c.resendOnBusy(a.m):
		if c.tr.t != nil {
			c.traceSent(trace.Acked, a.m, a.seq, status, 0, 0)
		}
		c.waitForResend(ch, now)
	default:
		if c.tr.t != nil {
			c.traceFinal(a, status)
		}
		c.finishFlight(ch, status)
	}
}

// traceFinal emits ACKED for the final ACK of the message in flight, and DONE
// for an item, END or grant, which end with it.
func (c *Core) traceFinal(a *ackSender, status int) {
	c.traceSent(trace.Acked, a.m, a.seq, status, 0, 0)
	if a.m.kind > wire.KindCancel {
		c.traceSent(trace.Done, a.m, a.seq, int(completionStatus(status)), 0, a.m.retx)
	}
}

func (c *Core) onProgressAck(ch int, seq uint8, offset int, now uint64) {
	a := &c.ch.ack[ch]
	match := a.m != nil && a.seq == seq && a.phase != phBusyWait && a.fragmented
	switch {
	case c.bothReliable() || !match:
		c.drop(DropUnsolicitedAck)
	case offset > a.sentEnd || offset >= len(a.m.payload):
		c.drop(DropBadAck)
	case offset > a.ackedOffset:
		a.ackedOffset = offset
		a.nextOffset = max(a.nextOffset, offset)
		a.retries, a.timeout = 0, c.lim.ackInitial(false)
		keep := a.outst[:0]
		for _, e := range a.outst {
			if int(e) > offset {
				keep = append(keep, e)
			}
		}
		a.outst = keep
		a.repeating = a.repeating && a.nextOffset < a.sentEnd
		c.rearm(ch, now)
	}
}
