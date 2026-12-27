package peer

// nonces is the nonce series of one peer (interop.md section 2): number k = 1,
// 2, ... is the low 32 bits of splitmix64(SEED xor ROLE_INDEX<<40 xor k), or 1
// if that is 0.
type nonces struct {
	seed  uint64
	role  uint64
	count uint64
}

func splitmix64(x uint64) uint64 {
	x += 0x9E3779B97F4A7C15
	z := (x ^ x>>30) * 0xBF58476D1CE4E5B9
	z = (z ^ z>>27) * 0x94D049BB133111EB
	return z ^ z>>31
}

// next returns the next nonce of the series.
func (n *nonces) next() uint32 {
	n.count++
	low := uint32(splitmix64(n.seed ^ n.role<<40 ^ n.count))
	if low == 0 {
		return 1
	}
	return low
}
