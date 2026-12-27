package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// receiveAcked applies the sequence rules of an acknowledged message (section 5.2).
func (c *Core) receiveAcked(d *wire.Data, now uint64) {
	rx := &c.ch.rx[d.Channel]
	switch d.Seq - rx.expected {
	case 0:
		c.currentAcked(d, rx, now)
	case 255:
		c.ctr[DropStaleSeq]++
		if rx.finished {
			rx.markFinal()
		}
	default:
		c.ctr[DropStaleSeq]++
	}
}

func (c *Core) currentAcked(d *wire.Data, rx *rxState, now uint64) {
	slot := c.matchSlot(d.Channel, true, d.Seq)
	switch {
	case !d.Frag:
		c.firstAcked(d, rx, now)
	case slot == nil && d.Offset > 0:
		c.answer(bare(d), ackBusy, rx, false)
	case slot == nil:
		c.firstAcked(d, rx, now)
	case d.Offset > 0:
		c.inSlot(d, slot, rx, now)
	default:
		c.overSlot(d, slot, rx, now)
	}
}

// overSlot: a FRAG at offset 0 with the seq of an open slot (section 5.4, after step 9).
func (c *Core) overSlot(d *wire.Data, slot *rxSlot, rx *rxState, now uint64) {
	st, _, _, hlen := c.readHead(d)
	switch v, s, _ := c.early(d, st, hlen); {
	case v == vBadFragment:
		c.ctr[DropBadFragment]++
	case v == vRefused:
		c.dropKey(d.Channel, true)
		c.answer(bare(d), s, rx, false)
	case c.completeInItself(d):
		c.firstAcked(d, rx, now)
	default:
		c.inSlot(d, slot, rx, now)
	}
}

func (c *Core) firstAcked(d *wire.Data, rx *rxState, now uint64) {
	v, s, a := c.judge(d)
	switch v {
	case vBadFragment:
		c.ctr[DropBadFragment]++
	case vRefused:
		if !d.Frag || c.completeInItself(d) {
			c.dropKey(d.Channel, true)
		}
		c.answer(bare(d), s, rx, false)
	default:
		c.admittedAcked(d, &a, rx, now)
	}
}

func (c *Core) admittedAcked(d *wire.Data, a *accepted, rx *rxState, now uint64) {
	msg := arrivedOf(d, a)
	payload := d.Body[a.hlen:]
	c.dropKey(d.Channel, true)
	if len(payload) == a.total {
		c.deliverAcked(msg, payload, rx, now)
		return
	}
	slot := c.takeSlot(d.Channel)
	if slot == nil {
		c.answer(msg, ackBusy, rx, true)
		return
	}
	c.openSlot(slot, d, a, payload, now)
	c.markProgress(rx, slot, false)
}

func (c *Core) inSlot(d *wire.Data, slot *rxSlot, rx *rxState, now uint64) {
	switch c.feed(slot, d.Offset, d.Body, now) {
	case slotComplete:
		msg := arrivedOfSlot(slot)
		payload := slot.buf[:slot.totalLen]
		slot.free()
		c.deliverAcked(msg, payload, rx, now)
	case slotCopied:
		c.markProgress(rx, slot, false)
	case slotBadFragment:
		c.ctr[DropBadFragment]++
	case slotDuplicate:
		c.ctr[DropStaleSeq]++
		c.markProgress(rx, slot, true)
	case slotGap:
		c.ctr[DropGap]++
		c.markProgress(rx, slot, true)
	}
}

func (c *Core) deliverAcked(msg arrived, payload []byte, rx *rxState, now uint64) {
	status := c.deliver(msg, payload, now)
	c.answer(msg, status, rx, status != ackOK)
}
