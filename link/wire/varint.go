package wire

// AppendVarint appends v as an unsigned LEB128 varint (spec.md section 1).
func AppendVarint(dst []byte, v uint32) []byte { return dst }

// ReadVarint reads a minimal varint of at most max bytes from b. It returns the
// value and its length. truncated is true when b ends inside the varint before
// max bytes; bad is true for a non-minimal varint, one that reaches max bytes
// with the continuation bit set, or any other that is out of range.
func ReadVarint(b []byte, max int) (v uint32, n int, truncated, bad bool) {
	return 0, 0, false, false
}
