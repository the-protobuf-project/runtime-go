package core

import (
	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// groupOf is the group of the events of a message of kind: PUBLISH to CANCEL
// are calls, the five streaming kinds are items.
func groupOf(kind uint8) trace.Mask {
	if kind <= wire.KindCancel {
		return trace.Calls
	}
	return trace.Items
}

// towardCallee says that a message of kind goes from the caller to the callee,
// or from a publisher to its receiver.
func towardCallee(kind uint8) bool {
	return kind != wire.KindReply && kind != wire.KindRItem && kind != wire.KindGrant
}

// named is an event of code for a message of an application channel. Side is 0
// when this end issued the call or the message (it sends REQUEST, CANCEL, ITEM,
// END and RGRANT and receives REPLY, RITEM and GRANT), 1 when the peer did.
func named(code trace.Code, channel, kind uint8, h *wire.Header, acked, outgoing bool) trace.Event {
	e := trace.Event{Code: code, Channel: channel, Kind: kind, ID: uint16(h.ID), CallID: uint16(h.CallID)}
	if towardCallee(kind) != outgoing {
		e.Side = 1
	}
	if acked {
		e.AckReq = 1
	}
	return e
}

// traceSent emits an event of a message that this end sends (channel 0 has none).
func (c *Core) traceSent(code trace.Code, m *txMsg, seq uint8, status, size, aux int) {
	if m.channel == 0 || !c.tr.wants(groupOf(m.kind)) {
		return
	}
	e := named(code, m.channel, m.kind, &m.hdr, m.acked, true)
	e.Seq, e.Status, e.Size, e.Aux = seq, uint8(status), uint32(size), uint32(aux)
	c.traceEmit(&e)
}

// traceCall emits an event of the call callID at this end: the caller's DONE
// (served false) or the callee's. The call is named by its REQUEST.
func (c *Core) traceCall(code trace.Code, served bool, channel, callID, status, aux int) {
	if !c.tr.wants(trace.Calls) {
		return
	}
	h := wire.Header{CallID: callID}
	e := named(code, uint8(channel), wire.KindRequest, &h, true, !served)
	e.Status, e.Aux = uint8(status), uint32(aux)
	c.traceEmit(&e)
}

// traceHandler emits HANDLER_BEGIN or HANDLER_END (with the result err as an ACK
// status) around the callback that handles a message that arrived.
func (c *Core) traceHandler(code trace.Code, channel, kind uint8, h *wire.Header, err error) {
	if !c.tr.wants(groupOf(kind)) {
		return
	}
	e := named(code, channel, kind, h, false, false)
	e.ID = 0
	if kind == wire.KindPublish || kind == wire.KindRequest {
		e.ID = uint16(h.ID)
	}
	if code == trace.HandlerEnd {
		s, _ := ackOfResult(err)
		e.Status = uint8(s)
	}
	c.traceEmit(&e)
}

// callDone emits DONE for the call of e, which ends at this end with status.
func (c *Core) callDone(e *issuedEntry, status Status) {
	if c.tr.t != nil {
		c.traceCall(trace.Done, false, e.channel, e.callID, int(status), e.retransmitted())
	}
}

// servedDone emits DONE for the served call of e, which ends at this end with status.
func (c *Core) servedDone(e *servedEntry, status Status) {
	if c.tr.t != nil {
		retx := 0
		if e.reply != nil {
			retx = e.reply.retx
		}
		c.traceCall(trace.Done, true, e.channel, e.callID, int(status), retx)
	}
}

// traceIn emits IN for a whole message that arrived and was admitted.
func (c *Core) traceIn(a *arrived, payload []byte) {
	if a.channel == 0 || !c.tr.wants(groupOf(a.kind)) {
		return
	}
	e := named(trace.In, a.channel, a.kind, &a.hdr, a.ackReq, false)
	e.Seq, e.Size = a.seq, uint32(len(payload))
	if a.kind == wire.KindReply {
		e.Status = uint8(replyStatus(a.hdr.Status))
	}
	c.traceEmit(&e)
}

// replyStatus is the status that a REPLY reports: one above 16 is UNKNOWN.
func replyStatus(s uint8) Status {
	if Status(s) > StatusUnauthenticated {
		return StatusUnknown
	}
	return Status(s)
}
