package core

// EventCode names a session or flow event (spec.md section 8.7). The numbers
// are those of TPP_LINK_EV_* in the C contract.
type EventCode uint8

// The events. Arg and Arg2 of an [Event] say what each one carries.
const (
	EventOpen            EventCode = iota + 1 // Arg: the agreed id count
	EventLost                                 // Arg: a [LostCause]
	EventCanSend                              // something was freed after a WOULD_BLOCK; no argument
	EventNamesDiffer                          // no application id is usable
	EventSchemasDiffer                        // the schema digests differ
	EventIncompatible                         // no common link version, once per peer nonce
	EventNoCodec                              // no common codec
	EventNotOpen                              // ESTABLISHED, never OPEN; Arg: the refused status
	EventCallCancelled                        // Arg: the call id of a served call the caller cancelled
	EventCallExpired                          // Arg: the call id of a served call whose deadline passed
	EventRequestEnd                           // Arg: the call id whose request stream ended
	EventStreamFailed                         // Arg: the call id; Arg2: the status of spec.md 7.5
	EventSecurityRefused                      // Arg: the ACK status of the refusal (spec.md sections 8.6, 10.3); a required side only
	EventSecurityDiffers                      // this side is required and the peer's SECURE bit is 0 (spec.md section 8.2); a required side only
)

// Event is one event with its arguments.
type Event struct {
	Code EventCode
	Arg  int32
	Arg2 int32
}

// Message is a publish that arrived. Payload is valid until OnMessage returns.
type Message struct {
	Channel, ID  int
	Acknowledged bool
	Payload      []byte
}

// Request is a call that arrived. Payload is valid until OnRequest returns.
type Request struct {
	Channel, ID, CallID int
	DeadlineMs          int // the relative field of the REQUEST, as it arrived
	Payload             []byte
}

// Item is an ITEM (at the callee) or an RITEM (at the caller) of a streaming
// call. Payload is valid until OnItem returns. The item counts as consumed only
// when the application calls Consume.
type Item struct {
	Channel, CallID int
	Reply           bool // false: an ITEM of the request stream; true: an RITEM
	Payload         []byte
}

// Completion is the end of a call, of an acknowledged publish or of a ping
// (spec.md section 7.5). Payload is valid until OnResult returns.
type Completion struct {
	CallID  int // 0 for an acknowledged publish and for a ping
	Channel int // 0 for a ping
	Status  Status
	Payload []byte
}

// Listener is the application side of one link: what the core reports. Its
// methods run inside the entry point that caused them, on the caller's
// goroutine. They may call Publish, Call, Cancel, Reply and Ping of the same
// core; every other entry point then returns [ErrBadState]. A returned error
// of OnMessage, OnRequest and OnItem becomes the ACK status: nil, [ErrBusy],
// [ErrNoHandler], [ErrUnknownID], [ErrUnsupported] or [ErrInvalidArgument]
// (answered MALFORMED); any other error is counted as HANDLER_BAD_RESULT. A
// callback that panics is contained: the core finishes the entry point in a
// consistent state, answers MALFORMED for a handler and raises the first panic
// again when the entry point returns to its caller.
type Listener interface {
	// OnMessage is called for a publish that arrived.
	OnMessage(m Message) error
	// OnRequest is called for a call that arrived; reply now or later.
	OnRequest(r Request) error
	// OnItem is called for an ITEM or an RITEM of a streaming call.
	OnItem(i Item) error
	// OnResult is called when a call, an acknowledged publish or a ping ends.
	OnResult(c Completion)
	// OnEvent is called for a session or flow event.
	OnEvent(e Event)
}
