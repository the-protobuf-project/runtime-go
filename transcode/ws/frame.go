package ws

// frame.go is the frame format of RFC 6455 5: parsing a client header and
// writing a server frame.

import (
	"bufio"
	"encoding/binary"
	"io"
	"slices"
)

// Opcode is the opcode of a frame.
type Opcode byte

// The opcodes of RFC 6455 5.2.
const (
	OpContinuation Opcode = 0x0
	OpText         Opcode = 0x1
	OpBinary       Opcode = 0x2
	OpClose        Opcode = 0x8
	OpPing         Opcode = 0x9
	OpPong         Opcode = 0xA
)

// control reports whether the opcode is a control frame.
func (o Opcode) control() bool { return o&0x8 != 0 }

// maxHeader is the longest header of a client frame: two bytes, a 64-bit length
// and the mask.
const maxHeader = 14

// header is a parsed frame header.
type header struct {
	fin    bool
	op     Opcode
	length uint64
	mask   [4]byte
}

// readHeader reads one client frame header and checks what the header alone can
// show: reserved bits, the opcode, the mask, the length encoding and the shape
// of a control frame. A violation is a [*ProtocolError].
//
// No extension is negotiated, so a reserved bit is always an error.
func readHeader(br *bufio.Reader) (header, error) {
	var h header
	var b [8]byte
	if _, err := io.ReadFull(br, b[:2]); err != nil {
		return h, err
	}
	h.fin = b[0]&0x80 != 0
	if b[0]&0x70 != 0 {
		return h, protocolError("reserved bits set")
	}
	h.op = Opcode(b[0] & 0x0f)
	switch h.op {
	case OpContinuation, OpText, OpBinary, OpClose, OpPing, OpPong:
	default:
		return h, protocolError("reserved opcode")
	}
	if b[1]&0x80 == 0 {
		return h, protocolError("client frame is not masked")
	}

	h.length = uint64(b[1] & 0x7f)
	switch h.length {
	case 126:
		if _, err := io.ReadFull(br, b[:2]); err != nil {
			return h, err
		}
		h.length = uint64(binary.BigEndian.Uint16(b[:2]))
		if h.length < 126 {
			return h, protocolError("length is not minimally encoded")
		}
	case 127:
		if _, err := io.ReadFull(br, b[:8]); err != nil {
			return h, err
		}
		h.length = binary.BigEndian.Uint64(b[:8])
		if h.length>>63 != 0 || h.length < 1<<16 {
			return h, protocolError("invalid 64-bit length")
		}
	}
	if h.op.control() && (!h.fin || h.length > 125) {
		return h, protocolError("control frame is fragmented or too long")
	}
	if _, err := io.ReadFull(br, h.mask[:]); err != nil {
		return h, err
	}
	return h, nil
}

// unmask applies the mask to b, which starts pos bytes into the payload, and
// returns the position after it.
func unmask(key [4]byte, pos int, b []byte) int {
	end := pos + len(b)
	// The key as it falls on the first byte, repeated to a word of eight.
	word := uint64(key[pos&3]) | uint64(key[(pos+1)&3])<<8 | uint64(key[(pos+2)&3])<<16 | uint64(key[(pos+3)&3])<<24
	word |= word << 32
	for len(b) >= 8 {
		binary.LittleEndian.PutUint64(b, binary.LittleEndian.Uint64(b)^word)
		b = b[8:]
	}
	for i := range b {
		b[i] ^= byte(word >> (8 * i))
	}
	return end
}

// AppendFrame appends one unmasked, unfragmented server frame to dst.
func AppendFrame(dst []byte, op Opcode, payload []byte) []byte {
	return AppendFrameParts(dst, op, payload)
}

// AppendFrameParts is [AppendFrame] for a payload in pieces.
func AppendFrameParts(dst []byte, op Opcode, parts ...[]byte) []byte {
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	dst = slices.Grow(dst, n+10)
	dst = append(dst, 0x80|byte(op))
	switch {
	case n < 126:
		dst = append(dst, byte(n))
	case n < 1<<16:
		dst = append(dst, 126, byte(n>>8), byte(n))
	default:
		dst = binary.BigEndian.AppendUint64(append(dst, 127), uint64(n))
	}
	for _, p := range parts {
		dst = append(dst, p...)
	}
	return dst
}

// closePayload is the body of a Close frame: the code, then the reason cut to
// the 123 bytes a control frame has room for (RFC 6455 5.5).
func closePayload(code int, reason string) []byte {
	if code == 0 {
		return nil
	}
	if len(reason) > 123 {
		reason = reason[:123]
		for len(reason) > 0 && !validTail(reason) {
			reason = reason[:len(reason)-1]
		}
	}
	return append(binary.BigEndian.AppendUint16(nil, uint16(code)), reason...)
}
