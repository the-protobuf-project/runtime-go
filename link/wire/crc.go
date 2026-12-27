package wire

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// ErrNotImplemented marks a function of the skeleton that has no body yet.
var ErrNotImplemented = errors.New("link/wire: not implemented")

// TrailerSize is the size of the CRC trailer in bytes (spec.md section 4.3).
const TrailerSize = 4

// Prefix returns the 8 bytes that start the input of the CRC (spec.md section
// 4.3): the sender's nonce then the receiver's nonce, each as a u32 little
// endian, or 8 zero bytes for a HELLO.
func Prefix(sender, receiver uint32) [8]byte {
	var p [8]byte
	binary.LittleEndian.PutUint32(p[0:], sender)
	binary.LittleEndian.PutUint32(p[4:], receiver)
	return p
}

// CRC32 returns CRC-32/ISO-HDLC over prefix then packet, as the vectors write
// it (the check value of "123456789" is 0xCBF43926).
func CRC32(prefix [8]byte, packet []byte) uint32 {
	return Checksum(prefix[:], packet)
}

// Checksum returns CRC-32/ISO-HDLC over prefix then packet, for a prefix of any
// length (the function cases of the vectors also use an empty one).
func Checksum(prefix, packet []byte) uint32 {
	return crc32.Update(crc32.ChecksumIEEE(prefix), crc32.IEEETable, packet)
}

// AppendTrailer appends packet and its 4-byte CRC trailer to dst.
func AppendTrailer(dst []byte, prefix [8]byte, packet []byte) []byte {
	dst = append(dst, packet...)
	return binary.LittleEndian.AppendUint32(dst, CRC32(prefix, packet))
}

// CheckTrailer strips the trailer of unit and reports whether the CRC matches
// the prefix. A unit shorter than 5 bytes is not ok (spec.md section 3.5 step
// 3); the stripped packet is returned either way.
func CheckTrailer(unit []byte, prefix [8]byte) (packet []byte, ok bool) {
	if len(unit) < TrailerSize {
		return nil, false
	}
	n := len(unit) - TrailerSize
	packet = unit[:n]
	if n == 0 {
		return packet, false
	}
	return packet, binary.LittleEndian.Uint32(unit[n:]) == CRC32(prefix, packet)
}
