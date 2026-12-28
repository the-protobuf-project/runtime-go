package can

import "errors"

// The datagram of the UDP frame port, one CAN frame each (docs/design-can.md): bytes 0 to 3 the identifier as a big-endian
// u32; byte 4 the flags (bit 0 EXT, bit 1 FD, bit 2 BRS, only with FD, bits 3 to 7 zero); byte 5 the data length n; then n bytes of data.
const (
	udpHeader = 6
	udpExt    = 1
	udpFD     = 2
	udpBRS    = 4
)

var errUDPFrame = errors.New("link/can: not a frame of the UDP port")

// lengthOK says whether a frame of the format may carry n bytes: 0 to 8, and with FD also 12, 16, 20, 24, 32, 48 and 64.
func lengthOK(n int, fd bool) bool {
	if n <= 8 {
		return true
	}
	if !fd {
		return false
	}
	switch n {
	case 12, 16, 20, 24, 32, 48, 64:
		return true
	}
	return false
}

// encodeUDP makes the datagram of a frame.
func encodeUDP(f Frame) []byte {
	b := make([]byte, udpHeader+len(f.Data))
	b[0], b[1], b[2], b[3] = byte(f.ID>>24), byte(f.ID>>16), byte(f.ID>>8), byte(f.ID)
	if f.Ext {
		b[4] |= udpExt
	}
	if f.FD {
		b[4] |= udpFD
		if f.BRS {
			b[4] |= udpBRS
		}
	}
	b[5] = byte(len(f.Data))
	copy(b[udpHeader:], f.Data)
	return b
}

// decodeUDP reads a datagram. A datagram that is not exactly 6 + n bytes long, that has a reserved bit,
// an identifier above its format, a length its format lacks, or BRS without FD is no frame.
func decodeUDP(b []byte) (Frame, error) {
	if len(b) < udpHeader || len(b) != udpHeader+int(b[5]) || b[4]&^(udpExt|udpFD|udpBRS) != 0 {
		return Frame{}, errUDPFrame
	}
	f := Frame{ID: uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3]),
		Ext: b[4]&udpExt != 0, FD: b[4]&udpFD != 0, BRS: b[4]&udpBRS != 0}
	n := int(b[5])
	if (f.BRS && !f.FD) || !lengthOK(n, f.FD) || (!f.Ext && f.ID > 0x7FF) || (f.Ext && f.ID > 0x1FFFFFFF) {
		return Frame{}, errUDPFrame
	}
	f.Data = append([]byte(nil), b[udpHeader:]...)
	return f, nil
}
