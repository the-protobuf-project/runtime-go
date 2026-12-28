package trace

// Version is the version of the event list (trace_version of
// docs/tracing-events.md). A consumer ignores a code or a field it does not know.
const Version = 1

// Event is one trace event. It is a value: the engine builds it on its stack,
// gives a copy to the hook and keeps nothing. No field points to data of the
// engine, and none holds payload, a key or a topic text. A field that does not
// apply to a code is 0.
type Event struct {
	// Code says which event this is.
	Code Code
	// Side is 0 when this end issued the call or the message, 1 when the peer did.
	Side uint8
	// Channel is the channel of the message, 0 for a session event.
	Channel uint8
	// Kind is the kind nibble of the message (spec.md 7.1: 0 PUBLISH, 1 REQUEST,
	// 2 REPLY, 3 CANCEL, 4 ITEM, 5 END, 6 RITEM, 7 GRANT, 8 RGRANT); on channel 0
	// the opcode.
	Kind uint8
	// Seq is the sequence number once the first packet of the message is taken.
	Seq uint8
	// AckReq is 1 for a message of the acknowledged sequence space (spec.md 5.2).
	AckReq uint8
	// Status depends on the code: an ACK status, a Link status or a handler result.
	Status uint8
	// PType is the packet type of a packet event: 0 HELLO, 1 DATA, 2 ACK, 3 SEALED.
	PType uint8
	// PFlags is the flag nibble of the control byte of a packet event.
	PFlags uint8
	// ID is the method or topic id where the header has one, else 0.
	ID uint16
	// CallID is the call id, 0 for a publish.
	CallID uint16
	// N is the number of the event on this link, +1 for each event that passed
	// the mask: a gap at the consumer is the number of events it lost.
	N uint32
	// MyNonce and PeerNonce are the key of the session; PeerNonce is 0 before it is known.
	MyNonce, PeerNonce uint32
	// Size is the payload bytes of a message, or the bytes of a unit or of a
	// packet body, by code.
	Size uint32
	// Aux depends on the code: a deadline, a retry number, a cause, a fragment offset.
	Aux uint32
	// NowMs is the time that the engine was given for the entry point that ran.
	NowMs uint64
	// AtNs is a monotonic stamp in nanoseconds, set by the layer that has a clock
	// (see Now); 0 in a bare core.
	AtNs int64
}

// Tracer receives the events of one link. Trace runs inside the entry point
// that caused the event, on the goroutine that owns the engine, and holds no
// lock of the runtime. It must not block and must not call the link: every
// entry point answers ErrBadState while it runs. A panic is contained and
// raised again when the entry point is done, as a listener's is.
type Tracer interface {
	// Trace is called once for each event that passes the mask.
	Trace(e Event)
}

// TracerFunc makes a Tracer of a function.
type TracerFunc func(e Event)

// Trace calls f.
func (f TracerFunc) Trace(e Event) { f(e) }
