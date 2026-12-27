package wire

import "errors"

// ErrNotImplemented marks a function of the skeleton that has no body yet.
var ErrNotImplemented = errors.New("link/wire: not implemented")

// Prefix returns the 8 bytes that start the input of the CRC (spec.md section
// 4.3): the sender's nonce then the receiver's nonce, each as a u32 little
// endian, or 8 zero bytes for a HELLO.
func Prefix(sender, receiver uint32) [8]byte { return [8]byte{} }

// CRC32 returns CRC-32/ISO-HDLC over prefix then packet, as the vectors write
// it (the check value of "123456789" is 0xCBF43926).
func CRC32(prefix [8]byte, packet []byte) uint32 { return 0 }

// AppendTrailer appends packet and its 4-byte CRC trailer to dst.
func AppendTrailer(dst []byte, prefix [8]byte, packet []byte) []byte { return dst }

// CheckTrailer strips the trailer of unit and reports whether the CRC matches
// the prefix. A unit shorter than 5 bytes is not ok (spec.md section 3.5 step
// 3); the stripped packet is returned either way.
func CheckTrailer(unit []byte, prefix [8]byte) (packet []byte, ok bool) { return nil, false }
