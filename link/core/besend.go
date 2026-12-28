package core

import (
	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// beSender queues the best-effort messages of one channel; its packets are
// taken one message at a time, in order.
type beSender struct {
	head, tail *txMsg
	nextSeq    uint8
}

func (b *beSender) takeSeq() uint8 {
	s := b.nextSeq
	b.nextSeq++
	return s
}

func (b *beSender) accept(m *txMsg) {
	m.beSeq, m.beOffset, m.bePacket, m.next = b.takeSeq(), 0, 0, nil
	if b.tail == nil {
		b.head = m
	} else {
		b.tail.next = m
	}
	b.tail = m
}

func (b *beSender) keptSize() int {
	if b.head != nil {
		return b.head.bePacket
	}
	return 0
}

func (b *beSender) end() { b.head, b.tail, b.nextSeq = nil, nil, 0 }

// takeBE builds the next packet of the best-effort message of ch into c.pkt.
func (c *Core) takeBE(ch int) bool {
	b := &c.ch.be[ch]
	m := b.head
	if m.bePacket == 0 {
		m.bePacket = c.packetSize()
	}
	end, _ := c.cut(m, m.beSeq, m.beOffset, c.cutSize(m, m.bePacket))
	if c.tr.t != nil {
		if m.beOffset == 0 {
			c.traceSent(trace.FirstOut, m, m.beSeq, 0, c.cutBody, 0)
		}
		if end >= len(m.payload) { // for a best-effort message DONE says that its last packet was taken
			c.traceSent(trace.Done, m, m.beSeq, 0, 0, 0)
		}
	}
	m.beOffset = end
	if end >= len(m.payload) {
		b.head = m.next
		if b.head == nil {
			b.tail = nil
		}
		m.release()
		c.freed()
	}
	return true
}

// queueClose queues the CLOSE of a local close (spec.md section 8.5).
func (c *Core) queueClose(reason int) {
	c.ch.closeQueued, c.ch.closeReason = true, uint8(reason)
	c.ch.closeSeq = c.ch.be[0].takeSeq()
}

func (c *Core) discardClose() {
	c.ch.closeQueued = false
	c.sec.dropClose()
}

// takeClose builds the queued CLOSE into c.pkt.
func (c *Core) takeClose() bool {
	if !c.ch.closeQueued {
		return false
	}
	c.ch.closeQueued = false
	c.body = append(c.body[:0], c.ch.closeReason)
	c.pkt = wire.AppendData(c.pkt[:0], wire.Data{Kind: 2, Seq: c.ch.closeSeq, Body: c.body})
	return true
}
