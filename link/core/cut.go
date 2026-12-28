package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

const dataFixed = 3 // control, channel and kind, seq

// cut builds the packet of m that starts at offset into c.pkt and returns the
// end offset it reaches and whether it is a fragment (spec.md section 6.1).
func (c *Core) cut(m *txMsg, seq uint8, offset, size int) (end int, frag bool) {
	d := wire.Data{AckReq: m.acked, Channel: m.channel, Kind: m.kind, Seq: seq}
	total := len(m.payload)
	c.body = c.body[:0]
	if m.hasHdr {
		c.body = wire.AppendHeader(c.body, m.kind, m.hdr)
	}
	head := len(c.body)
	switch {
	case offset == 0 && dataFixed+head+total <= size:
		c.body = append(c.body, m.payload...)
		d.Body = c.body
		end = total
	case offset == 0:
		room := size - dataFixed - 1 - varSize(total) - head
		end = min(room, total)
		d.Frag, d.TotalLen = true, total
		c.body = append(c.body, m.payload[:end]...)
		d.Body = c.body
	default:
		room := size - dataFixed - varSize(offset)
		end = offset + min(room, total-offset)
		d.Frag, d.Offset = true, offset
		d.Body = m.payload[offset:end]
	}
	c.cutBody = len(d.Body)
	c.pkt = wire.AppendData(c.pkt[:0], d)
	return end, d.Frag
}

// varSize is the length of a varint.
func varSize(v int) int {
	switch {
	case v < 1<<7:
		return 1
	case v < 1<<14:
		return 2
	}
	return 3
}
