package isotp

// IDFixed is the identifier of a frame of the fixed 29-bit form from node sa to node
// ta with priority p (0 to 7): (p << 26) | 0xDA0000 | (ta << 8) | sa. The caller checks the ranges ([CheckFixed]).
func IDFixed(p, ta, sa int) uint32 {
	return uint32(p)<<26 | 0xDA0000 | uint32(ta)<<8 | uint32(sa)
}

// IDAccept reports whether a node with address own and peer address peer takes a
// frame of this 29-bit identifier: bits 25 to 0 must be 0xDA, own as TA, peer as SA.
// The priority (bits 28 to 26) is not looked at, so each end chooses its own.
func IDAccept(own, peer int, id uint32) bool {
	return id&0x03FFFFFF == 0xDA0000|uint32(own)<<8|uint32(peer)
}

// MaxPacket is the default own max_packet of a unit size u: u - 4.
func MaxPacket(u int) int { return u - 4 }

// UnitSize is the largest unit this node sends: min(u, peerMaxPacket + 4). A unit
// size counts the trailer of 4 bytes and a max_packet does not.
func UnitSize(u, peerMaxPacket int) int {
	if peerMaxPacket+4 < u {
		return peerMaxPacket + 4
	}
	return u
}
