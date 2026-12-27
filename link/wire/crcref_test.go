package wire

import "hash/crc32"

// crcOf is the CRC-32/ISO-HDLC of b alone, for the check value of the standard.
func crcOf(b []byte) uint32 { return crc32.ChecksumIEEE(b) }
