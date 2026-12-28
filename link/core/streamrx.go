package core

import (
	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// streamOf finds the stream state that an incoming stream message names:
// ITEM, END and RGRANT the served call, RITEM and GRANT the issued one.
func (c *Core) streamOf(kind uint8, callID int) *streamState {
	switch kind {
	case wire.KindItem, wire.KindEnd, wire.KindRGrant:
		if e := c.handling(callID); e != nil {
			return &e.stream
		}
	default:
		if e := c.openIssued(callID); e != nil {
			return &e.stream
		}
	}
	return nil
}

// callAdmitStream is admission step 8 for the stream kinds (spec.md section
// 5.4): -1 goes on; OK ends the message at once; MALFORMED breaks the window.
func (c *Core) callAdmitStream(kind uint8, h *wire.Header) int {
	st := c.streamOf(kind, h.CallID)
	if st == nil {
		return ackOK
	}
	afterEnd := (kind == wire.KindItem || kind == wire.KindEnd) && st.ended
	outside := (kind == wire.KindItem || kind == wire.KindRItem) && st.received == st.granted
	if afterEnd || outside {
		return ackMalformed
	}
	return -1
}

// deliverStream completes a stream message (spec.md section 7.7).
func (c *Core) deliverStream(ch int, kind uint8, h *wire.Header, payload []byte) int {
	st := c.streamOf(kind, h.CallID)
	if st == nil {
		return ackOK
	}
	switch kind {
	case wire.KindItem, wire.KindRItem:
		if c.tr.t != nil {
			c.traceHandler(trace.HandlerBegin, uint8(ch), kind, h, nil)
		}
		err := c.rep.item(Item{Channel: ch, CallID: h.CallID, Reply: kind == wire.KindRItem, Payload: payload})
		if c.tr.t != nil {
			c.traceHandler(trace.HandlerEnd, uint8(ch), kind, h, err)
		}
		status := c.handlerStatus(err)
		if status == ackOK {
			if st = c.streamOf(kind, h.CallID); st != nil {
				st.received++ // the handler may have ended the call
			}
		}
		return status
	case wire.KindEnd:
		st.ended = true
		c.rep.event(EventRequestEnd, int32(h.CallID), 0)
	default:
		if st.applyGrant(h.Limit) {
			c.freed()
		}
	}
	return ackOK
}
