package trace

// Code names an event. The numbers are those of docs/tracing-events.md,
// section 2, and of TraceCode in the Kotlin runtime.
type Code uint8

// The codes. 0 is no event.
const (
	SessionOpen  Code = 1  // the state became OPEN; Aux: the agreed id count
	SessionLost  Code = 2  // after the completions of everything in flight; Aux: the cause (spec.md 8.7), none for a local close
	Start        Code = 3  // a call, publish or stream message was accepted by the sender; Size: payload, Aux: deadline_ms of a REQUEST
	FirstOut     Code = 4  // the first packet of the message was taken; Seq is known; Size: bytes of the packet body
	Retx         Code = 5  // a packet was taken again, after a timer or a BUSY; Aux: the number of the retry; Size: as FirstOut
	Acked        Code = 6  // the final ACK of an own message arrived; Status: the ACK status
	In           Code = 7  // a whole message arrived and was admitted; Size: payload; Status: for a REPLY its call status
	HandlerBegin Code = 8  // the handler of a REQUEST, PUBLISH or item starts
	HandlerEnd   Code = 9  // the handler returned; Status: its result as an ACK status
	ReplyQueued  Code = 10 // the reply of the callee was accepted; Status: the call status, Size: response bytes
	Done         Code = 11 // the call or message is finished here; Status: the Link status (spec.md 7.5), Aux: retransmissions
	PktOut       Code = 12 // a unit was handed to the transport; Size: unit bytes, Aux: the fragment offset
	PktIn        Code = 13 // a unit was received and parsed; the fields of PktOut
	PktDrop      Code = 14 // a received unit was dropped; Aux: the counter of the reason, Size: unit bytes
)

var codeNames = [...]string{"NONE", "SESSION_OPEN", "SESSION_LOST", "START", "FIRST_OUT", "RETX", "ACKED", "IN",
	"HANDLER_BEGIN", "HANDLER_END", "REPLY_QUEUED", "DONE", "PKT_OUT", "PKT_IN", "PKT_DROP"}

// String returns the name that the design and the other runtimes use, for example FIRST_OUT.
func (c Code) String() string {
	if int(c) < len(codeNames) {
		return codeNames[c]
	}
	return "?"
}
