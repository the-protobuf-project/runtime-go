package peer

import (
	"math"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

const (
	flagBoundaries = 1
	flagIntegrity  = 2
	flagOrdered    = 4
	flagReliable   = 8
	noTrailer      = flagIntegrity | flagOrdered
	crcSize        = 4
	maxNames       = 12256
	namesDigest    = 0x50A4C0DE
	schemaDigest   = 0x5EED
	codecRaw       = 0
)

// toInt turns an unsigned 32-bit number into an int; values above 2^31-1 stay
// "too large" for the core (every limit of the core is lower).
func toInt(v uint32) int {
	if v > math.MaxInt32 {
		return math.MaxInt32
	}
	return int(v)
}

// facts are the transport facts that FLAGS and UNIT of an init give.
func (p initParams) facts() core.Facts {
	return core.Facts{
		MTU:        toInt(p.unit),
		Boundaries: p.flags&flagBoundaries != 0,
		Integrity:  p.flags&flagIntegrity != 0,
		Ordered:    p.flags&flagOrdered != 0,
		Reliable:   p.flags&flagReliable != 0,
	}
}

// config is the configuration that init builds (interop.md section 2):
// max_packet is UNIT-4 with the CRC trailer and UNIT when FLAGS has both
// INTEGRITY and ORDERED; the names digest of the page is d(n), the digests
// d(0)..d(n-1) are 0.
func (p initParams) config() core.Config {
	unit, ids := toInt(p.unit), toInt(p.ids)
	maxPacket := unit - crcSize
	if p.flags&noTrailer == noTrailer {
		maxPacket = unit
	}
	var digests []uint32
	if ids >= 1 && ids <= maxNames {
		digests = make([]uint32, ids+1)
		digests[ids] = namesDigest
	}
	return core.Config{
		MaxPacket:    maxPacket,
		Channels:     toInt(p.channels),
		MaxMessage:   toInt(p.maxMessage),
		RxSlots:      toInt(p.rxSlots),
		TxSlots:      toInt(p.txSlots),
		MaxCalls:     toInt(p.maxCalls),
		NamesCount:   ids,
		NamesDigests: digests,
		SchemaDigest: schemaDigest,
		Codecs:       []uint8{codecRaw},
		StreamWindow: toInt(p.streamWindow),
	}
}
