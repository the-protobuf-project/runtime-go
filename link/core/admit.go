package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// accepted is a message that passed admission (spec.md section 5.4).
type accepted struct {
	kind   uint8
	hdr    wire.Header
	hasHdr bool
	hlen   int // length of the message header in the body
	total  int // length of the whole payload
}

type verdict uint8

const (
	vAccepted verdict = iota
	vRefused
	vBadFragment
)

// parseHead reads the message header of a first packet: its status is OK, UNSUPPORTED
// or MALFORMED (spec.md section 5.4 steps 4 and 5).
func (c *Core) parseHead(d *wire.Data) (status int, h wire.Header, has bool, hlen int) {
	first := !d.Frag || d.Offset == 0
	if d.Channel == 0 || !first {
		if d.Frag && first && len(d.Body) == 0 {
			return ackMalformed, h, false, 0
		}
		return ackOK, h, false, 0
	}
	k := d.Kind
	if k > wire.KindRGrant || (k >= wire.KindItem && c.lim.streamWindow == 0) {
		return ackUnsupported, h, false, 0
	}
	h, payload, ok := wire.ParseHeader(k, d.Body)
	switch {
	case !ok:
		return ackMalformed, h, false, 0
	case wire.HasNoPayload(k) && d.Frag, !wire.HasNoPayload(k) && d.Frag && len(payload) == 0:
		return ackMalformed, h, false, 0
	}
	return ackOK, h, true, len(d.Body) - len(payload)
}

// readHead is steps 3 to 5: the state, the opcode, the message header.
func (c *Core) readHead(d *wire.Data) (status int, h wire.Header, has bool, hlen int) {
	if d.Channel != 0 && !c.ch.setupRecv {
		return ackNotOpen, h, false, 0
	}
	if d.Channel == 0 {
		if s := c.opcodeStatus(d.Kind); s != ackOK {
			return s, h, false, 0
		}
	}
	return c.parseHead(d)
}

// early is the part of admission that needs no size and no id: it answers
// at once or drops a first fragment that is longer than its total_len.
func (c *Core) early(d *wire.Data, status, hlen int) (verdict, int, bool) {
	switch {
	case status != ackOK:
		return vRefused, status, true
	case d.Frag && len(d.Body)-hlen > d.TotalLen:
		return vBadFragment, 0, true
	}
	return vAccepted, 0, false
}

// judge runs admission steps 3 to 8 on a whole packet or a first fragment.
func (c *Core) judge(d *wire.Data) (verdict, int, accepted) {
	st, h, has, hlen := c.readHead(d)
	if v, s, done := c.early(d, st, hlen); done {
		return v, s, accepted{}
	}
	total := len(d.Body) - hlen
	if d.Frag {
		total = d.TotalLen
	}
	limit := c.lim.maxMessage
	if d.Channel == 0 {
		limit = controlLimit
	}
	if total > limit {
		return vRefused, ackTooLarge, accepted{}
	}
	if s := c.idCheck(d.Kind, &h, has); s >= 0 {
		return vRefused, s, accepted{}
	}
	return vAccepted, 0, accepted{kind: d.Kind, hdr: h, hasHdr: has, hlen: hlen, total: total}
}

// idCheck is step 8: the id of a PUBLISH or REQUEST and the call of the rest.
// It returns -1 to go on, else the status that answers the message (OK too).
func (c *Core) idCheck(kind uint8, h *wire.Header, has bool) int {
	switch {
	case !has:
		return -1
	case kind >= wire.KindItem:
		return c.callAdmitStream(kind, h)
	case kind != wire.KindPublish && kind != wire.KindRequest:
		return -1
	case h.ID < firstID || h.ID >= firstID+c.s.agreedNames:
		return ackUnknownID
	case kind == wire.KindRequest:
		return c.callAdmitRequest(h)
	}
	return -1
}

// completeInItself: a FRAG packet at offset 0 whose payload is the whole message.
func (c *Core) completeInItself(d *wire.Data) bool {
	if !d.Frag || d.Offset != 0 {
		return false
	}
	st, _, _, hlen := c.parseHead(d)
	return st == ackOK && len(d.Body)-hlen == d.TotalLen
}
