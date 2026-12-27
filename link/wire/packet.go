package wire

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
