package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// slotResult is what a fragment did to a slot (spec.md section 6.2).
type slotResult uint8

const (
	slotCopied slotResult = iota
	slotComplete
	slotBadFragment
	slotDuplicate
	slotGap
)

// rxSlot reassembles one fragmented message, keyed by (channel, ACKREQ).
type rxSlot struct {
	used                        bool
	channel, seq, kind          uint8
	ackReq, hasHdr              bool
	hdr                         wire.Header
	totalLen, nextOffset, count int
	buf                         []byte
	deadline                    uint64
}

func (s *rxSlot) matches(ch uint8, ackReq bool, seq uint8) bool {
	return s.used && s.channel == ch && s.ackReq == ackReq && s.seq == seq
}

func (s *rxSlot) holds(ch uint8, ackReq bool) bool {
	return s.used && s.channel == ch && s.ackReq == ackReq
}

// matchSlot finds the slot of a packet: channel, ACKREQ and seq all equal.
func (c *Core) matchSlot(ch uint8, ackReq bool, seq uint8) *rxSlot {
	for i := range c.ch.slots {
		if s := &c.ch.slots[i]; s.matches(ch, ackReq, seq) {
			return s
		}
	}
	return nil
}

// takeSlot takes a free slot: channel 0 has its own, the others share the pool.
func (c *Core) takeSlot(ch uint8) *rxSlot {
	pool := c.ch.slots
	if ch == 0 {
		pool = pool[len(pool)-1:]
	} else {
		pool = pool[:len(pool)-1]
	}
	for i := range pool {
		if !pool[i].used {
			return &pool[i]
		}
	}
	return nil
}

// openSlot starts the reassembly of a message with its first fragment.
func (c *Core) openSlot(s *rxSlot, d *wire.Data, a *accepted, first []byte, now uint64) {
	*s = rxSlot{used: true, channel: d.Channel, ackReq: d.AckReq, seq: d.Seq, kind: a.kind, hdr: a.hdr,
		hasHdr: a.hasHdr, totalLen: a.total, nextOffset: len(first), count: 1, buf: s.buf,
		deadline: plus(now, c.lim.reassemblyMs)}
	copy(s.buf, first)
}

// freeSlot releases a slot without telling anybody.
func (s *rxSlot) free() { s.used, s.hasHdr, s.deadline = false, false, never }

// abandon frees a slot and releases the call entry its REQUEST had reserved.
func (c *Core) abandon(s *rxSlot) {
	req := s.hasHdr && s.kind == wire.KindRequest
	hdr := s.hdr
	s.free()
	if req {
		c.callAbandoned(hdr, ackOK)
	}
}

// dropKey frees the slot of a key (a whole message of the key arrived).
func (c *Core) dropKey(ch uint8, ackReq bool) {
	for i := range c.ch.slots {
		if s := &c.ch.slots[i]; s.holds(ch, ackReq) {
			c.abandon(s)
		}
	}
}

func (c *Core) clearSlots() {
	for i := range c.ch.slots {
		if s := &c.ch.slots[i]; s.used {
			c.abandon(s)
		}
	}
}

// slotTimeout frees a slot that no fragment reached in time.
func (c *Core) slotTimeout(i int) {
	s := &c.ch.slots[i]
	s.deadline = never
	if s.used {
		c.abandon(s)
	}
}

// feed gives a continuation fragment to its slot.
func (c *Core) feed(s *rxSlot, offset int, data []byte, now uint64) slotResult {
	var r slotResult
	switch {
	case offset < s.nextOffset:
		r = slotDuplicate
	case offset > s.nextOffset:
		r = slotGap
	case offset+len(data) > s.totalLen:
		r = slotBadFragment
	default:
		copy(s.buf[s.nextOffset:], data)
		s.nextOffset += len(data)
		s.count++
		r = slotCopied
		if s.nextOffset == s.totalLen {
			r = slotComplete
		}
	}
	if r != slotBadFragment {
		s.deadline = plus(now, c.lim.reassemblyMs)
	}
	return r
}
