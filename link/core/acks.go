package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// onAck runs spec.md section 6.3 on an ACK.
func (c *Core) onAck(a *wire.Ack, now uint64) {
	ch := int(a.Channel)
	switch {
	case ch >= c.lim.channels:
		c.ctr[DropNoChannel]++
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
		c.ctr[DropUnsolicitedAck]++
	case status == ackBusy && a.sends < maxSends && c.resendOnBusy(a.m):
		c.waitForResend(ch, now)
	default:
		c.finishFlight(ch, status)
	}
}

func (c *Core) onProgressAck(ch int, seq uint8, offset int, now uint64) {
	a := &c.ch.ack[ch]
	match := a.m != nil && a.seq == seq && a.phase != phBusyWait && a.fragmented
	switch {
	case c.bothReliable() || !match:
		c.ctr[DropUnsolicitedAck]++
	case offset > a.sentEnd || offset >= len(a.m.payload):
		c.ctr[DropBadAck]++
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
