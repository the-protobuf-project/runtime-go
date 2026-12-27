package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// receive is the entry of the rx pipeline: a stream binding cuts frames first.
func (c *Core) receive(data []byte, now uint64) {
	c.rxNow = now
	if c.split != nil {
		c.split.Feed(data, c.emit)
		return
	}
	c.unit(data)
}

// onFrame takes what the splitter found: a unit or the reason it dropped one.
func (c *Core) onFrame(content []byte, drop wire.DropReason) {
	if drop != 0 {
		c.ctr[drop-1]++
		return
	}
	c.unit(content)
}

// unit runs steps 1 to 7 of spec.md section 3.5 on one deframed unit.
func (c *Core) unit(b []byte) {
	if len(b) > 0 {
		c.ctr[PacketsIn]++
	}
	if d := c.checkControl(b); d != 0 {
		c.ctr[d-1]++
		return
	}
	pkt := b
	if c.bind.crc {
		if len(b) <= crcSize {
			c.ctr[DropCRC]++
			return
		}
		prefix := wire.Prefix(0, 0)
		compare := true
		if wire.Type(b[0]>>4&3) != wire.TypeHello {
			prefix = wire.Prefix(c.s.peerNonce, c.s.myNonce)
			compare = c.s.isOpenSession()
		}
		var ok bool
		pkt, ok = wire.CheckTrailer(b, prefix)
		if compare && !ok {
			c.ctr[DropCRC]++
			return
		}
	}
	if len(pkt) > c.lim.maxPacket {
		c.ctr[DropOversize]++
		return
	}
	if wire.Type(pkt[0]>>4&3) == wire.TypeSealed {
		c.sealedRx(pkt)
		return
	}
	p, d := wire.Parse(pkt)
	if d != 0 {
		c.ctr[d-1]++
		return
	}
	c.byState(&p)
}

// checkControl is step 2: the format, then the type, before any CRC.
func (c *Core) checkControl(b []byte) wire.DropReason {
	switch {
	case len(b) == 0:
		return wire.DropEmptyFrame
	case b[0]>>6 != 0:
		return wire.DropBadFormat
	case wire.Type(b[0]>>4&3) == wire.TypeSealed && !c.sec.required:
		return wire.DropBadType
	}
	return 0
}

// byState is steps 6 and 7: what each packet does in each state (section 8.3).
func (c *Core) byState(p *wire.Packet) {
	switch {
	case c.s.state == StateClosed:
		c.ctr[DropNotEstablished]++
	case p.Type == wire.TypeHello:
		c.onHello(&p.Hello, c.rxNow)
	case c.s.state == StateHello:
		c.ctr[DropNotEstablished]++
		c.hello.sendStray(c.rxNow)
	case c.plainDropped(p):
	case p.Type == wire.TypeData:
		c.onData(&p.Data, c.rxNow)
	case p.Type == wire.TypeAck:
		c.onAck(&p.Ack, c.rxNow)
	}
}
