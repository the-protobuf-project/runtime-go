package peer

import (
	"strconv"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

var eventNames = map[core.EventCode]string{
	core.EventOpen: "OPEN", core.EventLost: "LOST", core.EventCanSend: "CAN_SEND",
	core.EventNamesDiffer: "NAMES_DIFFER", core.EventSchemasDiffer: "SCHEMAS_DIFFER",
	core.EventIncompatible: "INCOMPATIBLE", core.EventNoCodec: "NO_CODEC",
	core.EventNotOpen: "NOT_OPEN", core.EventCallCancelled: "CALL_CANCELLED",
	core.EventCallExpired: "CALL_EXPIRED", core.EventRequestEnd: "REQUEST_END",
	core.EventStreamFailed: "STREAM_FAILED", core.EventSecurityRefused: "SECURITY_REFUSED",
	core.EventSecurityDiffers: "SECURITY_DIFFERS",
}

func itoa(n int) string { return strconv.Itoa(n) }

// listener is the application side of the peer: each callback becomes one line
// of the answer being built, in the order the callbacks run. The handlers
// return nil and reply to nothing. line is where the lines go.
type listener struct {
	line func(string)
	tags *tagTable
}

func (l *listener) OnMessage(m core.Message) error {
	ack := "0"
	if m.Acknowledged {
		ack = "1"
	}
	l.line("message " + itoa(m.Channel) + " " + itoa(m.ID) + " " + ack + " " + encodeHex(m.Payload))
	return nil
}

func (l *listener) OnRequest(r core.Request) error {
	l.line("request " + itoa(r.CallID) + " " + itoa(r.Channel) + " " + itoa(r.ID) + " " +
		itoa(r.DeadlineMs) + " " + encodeHex(r.Payload))
	return nil
}

// OnItem names an ITEM (callee) by its call id and an RITEM (caller) by the tag
// that started the call (interop.md section 8.3); an RITEM of a call that no
// tag names is answered NO_HANDLER and gets no line.
func (l *listener) OnItem(i core.Item) error {
	if !i.Reply {
		l.line("item " + itoa(i.CallID) + " " + encodeHex(i.Payload))
		return nil
	}
	tag, ok := l.tags.tagOf(i.CallID)
	if !ok {
		return core.ErrNoHandler
	}
	l.line("ritem " + strconv.FormatUint(uint64(tag), 10) + " " + encodeHex(i.Payload))
	return nil
}

func (l *listener) OnResult(c core.Completion) {
	tag, ok := l.tags.take(c.CallID, c.Channel)
	if !ok {
		return
	}
	t, s := strconv.FormatUint(uint64(tag), 10), itoa(int(c.Status))
	if c.CallID != 0 {
		l.line("result " + t + " " + s + " " + encodeHex(c.Payload))
		return
	}
	l.line("done " + t + " " + s)
}

func (l *listener) OnEvent(e core.Event) {
	s := "event " + eventNames[e.Code] + " " + strconv.Itoa(int(e.Arg))
	if e.Code == core.EventStreamFailed {
		s += " " + strconv.Itoa(int(e.Arg2))
	}
	l.line(s)
}
