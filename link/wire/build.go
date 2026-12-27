package wire

import "encoding/binary"

// AppendHello appends the HELLO packet to dst.
func AppendHello(dst []byte, h Hello) []byte {
	var c byte
	if h.Echo {
		c = 1
	}
	dst = append(dst, c, h.Versions)
	dst = binary.LittleEndian.AppendUint32(dst, h.MyNonce)
	dst = binary.LittleEndian.AppendUint32(dst, h.EchoNonce)
	dst = binary.LittleEndian.AppendUint16(dst, h.MaxPacket)
	dst = binary.LittleEndian.AppendUint16(dst, h.MaxMessage)
	dst = append(dst, h.FragWindow, h.Capabilities)
	return binary.LittleEndian.AppendUint16(dst, h.NamesCount)
}

// AppendData appends the DATA packet to dst. In a continuation fragment the
// caller puts the kind of the first fragment in Kind (spec.md section 3.2).
func AppendData(dst []byte, d Data) []byte {
	c := byte(TypeData) << 4
	if d.Frag {
		c |= 1
	}
	if d.AckReq {
		c |= 2
	}
	dst = append(dst, c, d.Channel<<4|d.Kind&15, d.Seq)
	if d.Frag {
		dst = AppendVarint(dst, uint32(d.Offset))
		if d.Offset == 0 {
			dst = AppendVarint(dst, uint32(d.TotalLen))
		}
	}
	return append(dst, d.Body...)
}

// AppendAck appends the ACK packet to dst.
func AppendAck(dst []byte, a Ack) []byte {
	c, status := byte(TypeAck)<<4, a.Status&15
	if a.Progress {
		c |= 1
		status = 0
	}
	dst = append(dst, c, a.Channel<<4|status, a.Seq)
	if a.Progress {
		dst = AppendVarint(dst, uint32(a.Offset))
	}
	return dst
}
