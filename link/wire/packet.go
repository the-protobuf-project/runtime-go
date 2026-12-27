package wire

import "encoding/binary"

// Type is the type of a packet (spec.md section 3.1).
type Type uint8

// The packet types. SEALED exists only in a build with security.
const (
	TypeHello Type = iota
	TypeData
	TypeAck
	TypeSealed
)

// Sizes and limits of the packet layout (spec.md sections 3.2 to 3.4).
const (
	// HelloSize is the size of a v1 HELLO.
	HelloSize = 18
	// FixedSize is the fixed part of a DATA and of an ACK packet.
	FixedSize = 3
	// MaxOffset is the largest fragment offset and progress offset.
	MaxOffset = 65534
	// MaxTotalLen is the largest total_len of a fragmented message.
	MaxTotalLen = 65535
	// MaxNames is the largest names_count of a HELLO.
	MaxNames = 12256
	// MinMaxPacket is the smallest max_packet of a HELLO.
	MinMaxPacket = 20
)

// Hello is a HELLO packet of 18 bytes or more (spec.md section 3.4).
type Hello struct {
	Echo         bool // flag E: I have seen my own nonce echoed
	Versions     uint8
	MyNonce      uint32
	EchoNonce    uint32
	MaxPacket    uint16
	MaxMessage   uint16
	FragWindow   uint8
	Capabilities uint8 // bit 0 RELIABLE, bit 1 SECURE, bits 7-4 stream window
	NamesCount   uint16
}

// Data is a DATA packet (spec.md section 3.2). Body holds the message header
// and the payload bytes of the packet, which [ParseHeader] splits.
type Data struct {
	Frag, AckReq       bool
	Channel, Kind, Seq uint8
	Offset, TotalLen   int // Offset and TotalLen are meaningful only when Frag
	Body               []byte
}

// Ack is an ACK packet (spec.md section 3.3).
type Ack struct {
	Progress bool
	Channel  uint8
	Status   uint8 // final status 0..15; 0 in a progress ACK
	Seq      uint8
	Offset   int // payload bytes received in order, in a progress ACK
}

// Packet is a parsed packet; only the field of its Type is meaningful.
type Packet struct {
	Type  Type
	Hello Hello
	Data  Data
	Ack   Ack
}

// Parse runs steps 2 and 5 of spec.md section 3.5 on a packet whose framing
// and CRC trailer are gone: the format, the type, the reserved flag bits, the
// fixed part and every packet-level varint, in the order of the specification.
// It returns the drop reason of the first failure, or 0. A SEALED packet is
// DropBadType: this build has no security (spec.md section 10.2). An empty
// input is DropEmptyFrame. Data.Body aliases b.
func Parse(b []byte) (Packet, DropReason) {
	if len(b) == 0 {
		return Packet{}, DropEmptyFrame
	}
	c := b[0]
	if c>>6 != 0 {
		return Packet{}, DropBadFormat
	}
	switch Type(c >> 4 & 3) {
	case TypeHello:
		return parseHello(b)
	case TypeData:
		return parseData(b)
	case TypeAck:
		return parseAck(b)
	}
	return Packet{}, DropBadType
}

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
