package wire

// maxVarintLen is the longest varint of any field of Link that a u32 can hold.
const maxVarintLen = 5

// AppendVarint appends v as an unsigned LEB128 varint (spec.md section 1).
func AppendVarint(dst []byte, v uint32) []byte {
	for v >= 0x80 {
		dst = append(dst, byte(v)|0x80)
		v >>= 7
	}
	return append(dst, byte(v))
}

// ReadVarint reads a minimal varint of at most max bytes from b. It returns the
// value and its length. truncated is true when b ends inside the varint before
// max bytes; bad is true for a non-minimal varint, one that reaches max bytes
// with the continuation bit set, or any other that is out of range. A max above
// 5 is taken as 5, the longest varint of a u32. The range of a field (for
// example 1..16383 for an id) is checked by the caller.
func ReadVarint(b []byte, max int) (v uint32, n int, truncated, bad bool) {
	if max > maxVarintLen {
		max = maxVarintLen
	}
	for i := 0; i < max; i++ {
		if i >= len(b) {
			return 0, i, true, false
		}
		c := b[i]
		if i == 4 && c > 0x0F {
			return 0, i + 1, false, true // does not fit a u32
		}
		v |= uint32(c&0x7F) << (7 * uint(i))
		if c&0x80 == 0 {
			if i > 0 && c == 0 {
				return 0, i + 1, false, true // non-minimal
			}
			return v, i + 1, false, false
		}
	}
	return 0, max, false, true // max bytes, continuation bit still set
}
