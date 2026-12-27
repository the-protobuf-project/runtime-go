package wire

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

// ParseHeader reads the message header of kind from the start of body and
// returns it with the payload that follows. ok is false for any header error
// (spec.md section 5.4 step 5: the message is answered MALFORMED).
func ParseHeader(kind uint8, body []byte) (h Header, payload []byte, ok bool) {
	return Header{}, nil, false
}

// AppendHeader appends the message header of kind to dst.
func AppendHeader(dst []byte, kind uint8, h Header) []byte { return dst }
