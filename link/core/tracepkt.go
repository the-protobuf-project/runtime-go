package core

import (
	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// fillUnit sets the size of a unit and the type and the flag nibble of its
// control byte. A SEALED packet and a unit that did not parse have nothing more
// (docs/tracing.md, section 4: no counter, tag or key byte is ever traced).
func fillUnit(e *trace.Event, control, bytes int) {
	e.Size = uint32(bytes)
	e.PType = uint8(control >> 4 & 3)
	e.PFlags = uint8(control & 0xF)
}

// fillPacket sets what the parsed packet p says: the channel, kind, seq and
// space of a DATA (with the fragment offset in Aux, and the id and the call id
// of a first fragment or a whole message), the channel, seq and status of an
// ACK (with the offset of a progress ACK in Aux). A HELLO has nothing more.
func fillPacket(e *trace.Event, p *wire.Packet) {
	switch p.Type {
	case wire.TypeData:
		d := &p.Data
		e.Channel, e.Kind, e.Seq = d.Channel, d.Kind, d.Seq
		if d.AckReq {
			e.AckReq = 1
		}
		if d.Frag {
			e.Aux = uint32(d.Offset)
		}
		if d.Channel != 0 && (!d.Frag || d.Offset == 0) {
			if h, _, ok := wire.ParseHeader(d.Kind, d.Body); ok {
				e.ID, e.CallID = uint16(h.ID), uint16(h.CallID)
			}
		}
	case wire.TypeAck:
		a := &p.Ack
		e.Channel, e.Seq = a.Channel, a.Seq
		if a.Progress {
			e.Aux = uint32(a.Offset)
		} else {
			e.Status = a.Status
		}
	}
}

// tracePacket emits PKT_IN or PKT_OUT for the unit of bytes whose parsed form
// is p (nil: it is sealed or did not parse) and whose control byte is control.
func (c *Core) tracePacket(code trace.Code, p *wire.Packet, control, bytes int) {
	if !c.tr.wants(trace.Packets) {
		return
	}
	e := trace.Event{Code: code}
	fillUnit(&e, control, bytes)
	if p != nil {
		fillPacket(&e, p)
	}
	c.traceEmit(&e)
}

// tracePktOut emits PKT_OUT for the unit that poll has built in c.pkt, CRC
// trailer included. A SEALED packet is its type and size only.
func (c *Core) tracePktOut() {
	pkt := c.pkt
	if c.bind.crc && len(pkt) > crcSize {
		pkt = pkt[:len(pkt)-crcSize]
	}
	if wire.Type(pkt[0]>>4&3) == wire.TypeSealed {
		c.tracePacket(trace.PktOut, nil, int(c.pkt[0]), len(c.pkt))
		return
	}
	p, d := wire.Parse(pkt)
	if d != 0 {
		c.tracePacket(trace.PktOut, nil, int(c.pkt[0]), len(c.pkt))
		return
	}
	c.tracePacket(trace.PktOut, &p, int(c.pkt[0]), len(c.pkt))
}

// drop counts a unit dropped for counter n and tells the hook (PKT_DROP).
func (c *Core) drop(n Counter) {
	c.ctr[n]++
	if c.tr.wants(trace.Packets) {
		e := trace.Event{Code: trace.PktDrop, Aux: uint32(n)}
		if c.tr.control >= 0 {
			fillUnit(&e, c.tr.control, c.tr.unit)
		} else {
			e.Size = uint32(c.tr.unit)
		}
		c.traceEmit(&e)
	}
}
