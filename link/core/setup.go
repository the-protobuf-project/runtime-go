package core

import "encoding/binary"

// The TLVs of a SETUP (spec.md section 8.5).
const (
	tlvNames  = 1
	tlvSchema = 2
	tlvCodecs = 3
	critical  = 0x80
)

// setupInfo is what a valid SETUP of the peer carries.
type setupInfo struct {
	namesCount  int
	namesDigest uint32
	schema      uint32
	codecs      [maxCodecs]uint8
	ncodecs     int
}

// parseSetup scans the TLVs left to right; the first failure decides.
func parseSetup(p []byte) (int, setupInfo) {
	var info setupInfo
	seen, status := 0, ackOK
	order := func(t int) bool {
		ok := seen&(1<<t) == 0 && seen>>t == 0
		if ok {
			seen |= 1 << t
		}
		return ok
	}
	for pos := 0; pos < len(p) && status == ackOK; {
		n := len(p)
		if len(p)-pos >= 2 {
			n = int(p[pos+1])
		}
		if pos+2+n > len(p) {
			status = ackMalformed
		} else {
			t, v := int(p[pos]), p[pos+2:pos+2+n]
			switch {
			case t == tlvNames && n == 6 && order(t):
				info.namesCount, info.namesDigest = int(binary.LittleEndian.Uint16(v)), binary.LittleEndian.Uint32(v[2:])
			case t == tlvSchema && n == 4 && order(t):
				info.schema = binary.LittleEndian.Uint32(v)
			case t == tlvCodecs && n >= 1 && n <= maxCodecs && order(t):
				info.ncodecs = copy(info.codecs[:], v)
			case t >= tlvNames && t <= tlvCodecs:
				status = ackMalformed
			case t >= critical:
				status = ackUnsupported
			}
		}
		pos += 2 + n
	}
	if status == ackOK && seen != 1<<tlvNames|1<<tlvSchema|1<<tlvCodecs {
		status = ackMalformed
	}
	return status, info
}

// ownNames is the (k, digest) this side sends in its NAMES TLV (section 8.5).
func (c *Core) ownNames() (int, uint32) {
	own := c.cfg.NamesCount
	agreed := min(own, c.s.peer.namesCount)
	k := own
	switch {
	case agreed == 0:
		k = 0
	case agreed < len(c.cfg.NamesDigests):
		k = agreed
	}
	if k == 0 || k >= len(c.cfg.NamesDigests) {
		return k, 0
	}
	return k, c.cfg.NamesDigests[k]
}

// buildSetup writes this side's SETUP payload into the channel 0 buffer.
func (c *Core) buildSetup() []byte {
	k, digest := c.ownNames()
	b := c.ch.ctl.buf[:0]
	b = append(b, tlvNames, 6)
	b = binary.LittleEndian.AppendUint16(b, uint16(k))
	b = binary.LittleEndian.AppendUint32(b, digest)
	b = append(b, tlvSchema, 4)
	b = binary.LittleEndian.AppendUint32(b, c.cfg.SchemaDigest)
	b = append(b, tlvCodecs, byte(len(c.cfg.Codecs)))
	return append(b, c.cfg.Codecs...)
}

// applyAgreement computes section 9 from the peer's SETUP and reports every
// difference, in the order of section 8.6.
func (c *Core) applyAgreement(info *setupInfo) {
	s := &c.s
	agreed := min(c.cfg.NamesCount, s.peer.namesCount)
	k, digest := c.ownNames()
	namesOK := agreed == 0 || (k == agreed && info.namesCount == agreed && digest == info.namesDigest)
	s.agreedNames = 0
	if namesOK {
		s.agreedNames = agreed
	}
	s.schemasEqual = info.schema == c.cfg.SchemaDigest
	s.txCodec, s.rxCodec = -1, -1
	peer := info.codecs[:info.ncodecs]
	for _, o := range c.cfg.Codecs {
		if has(peer, o) {
			s.txCodec = int(o)
			break
		}
	}
	for _, p := range peer {
		if has(c.cfg.Codecs, p) {
			s.rxCodec = int(p)
			break
		}
	}
	if !namesOK {
		c.rep.event(EventNamesDiffer, 0, 0)
	}
	if !s.schemasEqual {
		c.rep.event(EventSchemasDiffer, 0, 0)
	}
	if s.txCodec < 0 {
		c.rep.event(EventNoCodec, 0, 0)
	}
}

func has(list []uint8, v uint8) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}
