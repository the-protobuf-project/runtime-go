package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// receiveBE applies the best-effort rules of spec.md section 5.2.
func (c *Core) receiveBE(d *wire.Data, now uint64) {
	rx := &c.ch.rx[d.Channel]
	switch {
	case d.Frag && d.Offset > 0:
		c.continuationBE(d, now)
	case rx.haveBe && (rx.lastBe-d.Seq) < beStaleWindow:
		c.ctr[DropStaleSeq]++
	default:
		c.firstBE(d, rx, now)
	}
}

func (c *Core) firstBE(d *wire.Data, rx *rxState, now uint64) {
	v, s, a := c.judge(d)
	if v == vBadFragment {
		c.ctr[DropBadFragment]++
		return
	}
	rx.lastBe, rx.haveBe = d.Seq, true
	c.dropKey(d.Channel, false)
	if v == vRefused {
		c.answered(bare(d), s)
		return
	}
	msg := arrivedOf(d, &a)
	payload := d.Body[a.hlen:]
	if len(payload) == a.total {
		c.answered(msg, c.deliver(msg, payload, now))
		return
	}
	if slot := c.takeSlot(d.Channel); slot != nil {
		c.openSlot(slot, d, &a, payload, now)
		return
	}
	c.answered(msg, ackBusy)
}

func (c *Core) continuationBE(d *wire.Data, now uint64) {
	slot := c.matchSlot(d.Channel, false, d.Seq)
	if slot == nil {
		c.ctr[DropNoSlot]++
		return
	}
	switch c.feed(slot, d.Offset, d.Body, now) {
	case slotComplete:
		msg := arrivedOfSlot(slot)
		payload := slot.buf[:slot.totalLen]
		slot.free()
		c.answered(msg, c.deliver(msg, payload, now))
	case slotBadFragment:
		c.ctr[DropBadFragment]++
	case slotDuplicate:
		c.ctr[DropStaleSeq]++
	case slotGap:
		c.ctr[DropGap]++
		c.abandon(slot)
	}
}
