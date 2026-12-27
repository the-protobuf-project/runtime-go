package wire

import "encoding/binary"

// Message kinds on channels 1..15 (spec.md section 7.1); on channel 0 the kind
// nibble is the control opcode.
const (
	KindPublish uint8 = iota
	KindRequest
	KindReply
	KindCancel
	KindItem
	KindEnd
	KindRItem
	KindGrant
	KindRGrant
)

// Limits of the fields of a message header (spec.md section 7.1).
const (
	// MaxID is the largest topic or method id.
	MaxID = 16383
	// MaxCallID is the largest call_id; 0 is a header error.
	MaxCallID = 65535
	// MaxDeadlineMs is the largest deadline_ms of a REQUEST; 0 is a header error.
	MaxDeadlineMs = 2097151
)

// Header is the message header of one kind. Only the fields that the kind has
// are meaningful: PUBLISH has ID; REQUEST has ID, CallID and DeadlineMs; REPLY
// has CallID and Status; CANCEL, ITEM, END and RITEM have CallID; GRANT and
// RGRANT have CallID and Limit.
type Header struct {
	ID         int
	CallID     int
	DeadlineMs int
	Status     uint8
	Limit      uint8
}

// HasNoPayload reports whether kind has no payload: CANCEL, END, GRANT and
// RGRANT (spec.md section 7.1).
func HasNoPayload(kind uint8) bool {
	return kind == KindCancel || kind == KindEnd || kind == KindGrant || kind == KindRGrant
}

// ParseHeader reads the message header of kind from the start of body and
// returns it with the payload that follows. ok is false for any header error
// (spec.md section 5.4 step 5: the message is answered MALFORMED): a cut-off,
// non-minimal or out-of-range field, a call_id of 0, a payload byte after a
// CANCEL, END, GRANT or RGRANT, and a kind that has no header (9 to 15). The
// caller has already answered UNSUPPORTED for a kind it does not know, and
// checks that a first fragment has a payload byte after its header.
func ParseHeader(kind uint8, body []byte) (h Header, payload []byte, ok bool) {
	pos := 0
	if kind == KindPublish || kind == KindRequest {
		u, n, truncated, bad := ReadVarint(body, 2)
		if truncated || bad || u < 1 || u > MaxID {
			return Header{}, nil, false
		}
		h.ID, pos = int(u), n
	}
	switch kind {
	case KindPublish:
		return h, body[pos:], true
	case KindRequest, KindReply, KindCancel, KindItem, KindEnd, KindRItem, KindGrant, KindRGrant:
	default:
		return Header{}, nil, false
	}
	if len(body)-pos < 2 {
		return Header{}, nil, false
	}
	h.CallID = int(binary.LittleEndian.Uint16(body[pos:]))
	pos += 2
	if h.CallID == 0 {
		return Header{}, nil, false
	}
	switch kind {
	case KindRequest:
		u, n, truncated, bad := ReadVarint(body[pos:], 3)
		if truncated || bad || u < 1 || u > MaxDeadlineMs {
			return Header{}, nil, false
		}
		h.DeadlineMs, pos = int(u), pos+n
	case KindReply, KindGrant, KindRGrant:
		if len(body) == pos {
			return Header{}, nil, false
		}
		if kind == KindReply {
			h.Status = body[pos]
		} else {
			h.Limit = body[pos]
		}
		pos++
	}
	if HasNoPayload(kind) && len(body) > pos {
		return Header{}, nil, false
	}
	return h, body[pos:], true
}

// AppendHeader appends the message header of kind to dst. The fields must be
// in range; a kind above 8 appends nothing.
func AppendHeader(dst []byte, kind uint8, h Header) []byte {
	if kind > KindRGrant {
		return dst
	}
	if kind == KindPublish || kind == KindRequest {
		dst = AppendVarint(dst, uint32(h.ID))
	}
	if kind == KindPublish {
		return dst
	}
	dst = binary.LittleEndian.AppendUint16(dst, uint16(h.CallID))
	switch kind {
	case KindRequest:
		dst = AppendVarint(dst, uint32(h.DeadlineMs))
	case KindReply:
		dst = append(dst, h.Status)
	case KindGrant, KindRGrant:
		dst = append(dst, h.Limit)
	}
	return dst
}
