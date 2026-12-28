package trace

// RecordKind says what a [Record] describes.
type RecordKind uint8

// The two kinds of record.
const (
	// KindCall is a call: START to DONE at the caller (side 0), IN to DONE at the callee (side 1).
	KindCall RecordKind = iota
	// KindPublish is a publish: START to DONE at the sender (side 0), IN to HANDLER_END at the receiver (side 1).
	KindPublish
)

// Key is what joins the records of the two ends of one call or publish
// (docs/tracing.md, section 2). A call is (the caller's nonce, the call id); a
// publish has no id of its own and is (the sender's nonce, the channel, the
// sequence space, the seq of its first packet), which repeats after 256
// messages of the channel.
type Key struct {
	Caller  uint32 // the nonce of the end that issued the call or sent the publish
	CallID  uint16 // 0 for a publish
	Publish bool
	Channel uint8 // a publish only
	Acked   bool  // a publish only
	Seq     uint8 // a publish only
}

// Record is one call or publish at one end: the events that the [Recorder]
// folded, oldest first. Times are the clock of this end: compare them inside
// one record only, never across two ends (docs/tracing.md, section 2). No
// moment carries a payload byte.
type Record struct {
	Kind        RecordKind
	Side        uint8 // 0: this end issued it, 1: the peer did
	CallerNonce uint32
	CalleeNonce uint32
	CallID      uint16
	Channel     uint8
	ID          uint16 // the method or topic id
	Seq         uint8  // the seq of the first packet of a publish
	Acked       bool   // a publish of the acknowledged space
	Lost        bool   // the session was lost before this record ended
	Moments     []Event
}

// Key returns the key that joins this record with the other end's.
func (r *Record) Key() Key {
	if r.Kind == KindCall {
		return Key{Caller: r.CallerNonce, CallID: r.CallID}
	}
	return Key{Caller: r.CallerNonce, Publish: true, Channel: r.Channel, Acked: r.Acked, Seq: r.Seq}
}

// Moment returns the first moment with this code. kind is the kind nibble of
// the message it names, or -1 for any.
func (r *Record) Moment(code Code, kind int) (Event, bool) {
	for _, e := range r.Moments {
		if e.Code == code && (kind < 0 || int(e.Kind) == kind) {
			return e, true
		}
	}
	return Event{}, false
}

// Ended reports whether the record has its last moment: DONE of a call or of a
// publish of the sender, HANDLER_END of a receiver.
func (r *Record) Ended() bool {
	if r.Kind == KindPublish && r.Side == 1 {
		_, ok := r.Moment(HandlerEnd, -1)
		return ok
	}
	_, ok := r.Moment(Done, -1)
	return ok
}

// Status returns the Link status (spec.md 7.5) at the end of the call, and false while it has no DONE.
func (r *Record) Status() (uint8, bool) {
	e, ok := r.Moment(Done, -1)
	return e.Status, ok
}

// Retransmissions is the number of packets of the REQUEST or of the publish that were taken again.
func (r *Record) Retransmissions() int {
	e, _ := r.Moment(Done, -1)
	return int(e.Aux)
}

// RequestBytes is the payload of the request or of the publish, 0 when no moment says.
func (r *Record) RequestBytes() int {
	if e, ok := r.Moment(Start, -1); ok {
		return int(e.Size)
	}
	e, _ := r.Moment(In, -1)
	return int(e.Size)
}

// ReplyBytes is the payload of the reply, 0 for a publish or when no moment says.
func (r *Record) ReplyBytes() int {
	if e, ok := r.Moment(ReplyQueued, -1); ok {
		return int(e.Size)
	}
	e, _ := r.Moment(In, 2)
	return int(e.Size)
}
