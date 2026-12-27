package wire

// crcOf is the CRC-32/ISO-HDLC of b alone, for the check value of the standard.
func crcOf(b []byte) uint32 { return Checksum(nil, b) }
