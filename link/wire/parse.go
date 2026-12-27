package wire

import "encoding/binary"

func parseHello(b []byte) (Packet, DropReason) {
	if len(b) < HelloSize {
		return Packet{}, DropTruncated
	}
	h := Hello{
		Echo:         b[0]&1 != 0,
		Versions:     b[1],
		MyNonce:      binary.LittleEndian.Uint32(b[2:]),
		EchoNonce:    binary.LittleEndian.Uint32(b[6:]),
		MaxPacket:    binary.LittleEndian.Uint16(b[10:]),
		MaxMessage:   binary.LittleEndian.Uint16(b[12:]),
		FragWindow:   b[14],
		Capabilities: b[15],
		NamesCount:   binary.LittleEndian.Uint16(b[16:]),
	}
	lo, hi := h.Versions&15, h.Versions>>4
	if lo < 1 || lo > hi || h.MyNonce == 0 || h.MaxPacket < MinMaxPacket ||
		h.MaxMessage < 1 || h.FragWindow < 1 || h.NamesCount > MaxNames {
		return Packet{}, DropBadHello
	}
	return Packet{Type: TypeHello, Hello: h}, 0
}

// varintField reads a packet-level varint of at most 3 bytes in lo..hi.
func varintField(b []byte, lo, hi int) (v, n int, drop DropReason) {
	u, n, truncated, bad := ReadVarint(b, 3)
	switch {
	case truncated:
		return 0, 0, DropTruncated
	case bad || int(u) < lo || int(u) > hi:
		return 0, 0, DropBadVarint
	}
	return int(u), n, 0
}

func parseData(b []byte) (Packet, DropReason) {
	if b[0]&0x0C != 0 {
		return Packet{}, DropReservedFlag
	}
	if len(b) < FixedSize {
		return Packet{}, DropTruncated
	}
	d := Data{Frag: b[0]&1 != 0, AckReq: b[0]&2 != 0, Channel: b[1] >> 4, Kind: b[1] & 15, Seq: b[2]}
	pos := FixedSize
	if d.Frag {
		off, n, drop := varintField(b[pos:], 0, MaxOffset)
		if drop != 0 {
			return Packet{}, drop
		}
		d.Offset, pos = off, pos+n
		if off == 0 {
			total, n, drop := varintField(b[pos:], 1, MaxTotalLen)
			if drop != 0 {
				return Packet{}, drop
			}
			d.TotalLen, pos = total, pos+n
		}
		if off > 0 && pos >= len(b) {
			return Packet{}, DropBadFragment
		}
	}
	d.Body = b[pos:]
	return Packet{Type: TypeData, Data: d}, 0
}

func parseAck(b []byte) (Packet, DropReason) {
	if b[0]&0x0E != 0 {
		return Packet{}, DropReservedFlag
	}
	if len(b) < FixedSize {
		return Packet{}, DropTruncated
	}
	a := Ack{Progress: b[0]&1 != 0, Channel: b[1] >> 4, Status: b[1] & 15, Seq: b[2]}
	if a.Progress {
		if a.Status != 0 {
			return Packet{}, DropReservedFlag
		}
		off, _, drop := varintField(b[FixedSize:], 1, MaxOffset)
		if drop != 0 {
			return Packet{}, drop
		}
		a.Offset = off
	}
	return Packet{Type: TypeAck, Ack: a}, 0
}
