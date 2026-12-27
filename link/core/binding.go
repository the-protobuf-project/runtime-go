package core

// crcSize is the size of the CRC trailer (section 4.3).
const crcSize = 4

// idleGapMs is the idle time after which a stream frame gets an extra 00 (section 4.4).
const idleGapMs = 100

// binding holds what Link turned on for the transport (section 4.2).
type binding struct {
	crc       bool // the CRC trailer: integrity or ordered is false
	framed    bool // COBS framing: boundaries is false
	reliable  bool // reliable and ordered: bit 0 of the HELLO capabilities
	mtu       int
	lastFrame uint64
}

func newBinding(f Facts) binding {
	return binding{crc: !f.Integrity || !f.Ordered, framed: !f.Boundaries,
		reliable: f.Reliable && f.Ordered, mtu: f.MTU, lastFrame: never}
}

// usable is the largest packet this side can send (section 4.2).
func (b *binding) usable() int {
	if b.crc && !b.framed {
		return b.mtu - crcSize
	}
	return b.mtu
}

// accepts reports whether m is a unit size this binding can use.
func (b *binding) accepts(m int) bool {
	lo := minUnit
	if b.crc && !b.framed {
		lo += crcSize
	}
	return m >= lo && m <= maxUnit
}

// wireUnitSize is the size of the buffer PollSend needs: the frame with its
// two delimiters and every COBS code byte, or the unit itself.
func (b *binding) wireUnitSize() int {
	if !b.framed {
		return b.mtu
	}
	n := b.mtu
	if b.crc {
		n += crcSize
	}
	return n + (n+253)/254 + 2
}

// takeFrame records that a frame is taken now and says whether it needs the
// extra 00 in front: the first one after up, or one 100 ms after the last.
func (b *binding) takeFrame(now uint64) bool {
	lead := elapsed(b.lastFrame, now, idleGapMs)
	b.lastFrame = now
	return lead
}
