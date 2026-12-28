package core

import (
	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// callAdmitRequest is admission step 8 for a REQUEST: it reserves an entry.
// It returns -1 to go on, else the status that answers the message.
func (c *Core) callAdmitRequest(h *wire.Header) int {
	idx := -1
	for i := range c.calls.served {
		if c.calls.served[i].state == ssFree {
			idx = i
			break
		}
	}
	switch {
	case c.findServed(h.CallID) != nil:
		return ackMalformed
	case idx < 0:
		return ackBusy
	}
	e := &c.calls.served[idx]
	e.state, e.callID = ssReserved, h.CallID
	e.stream.start(c.s.peer.streamWindow, c.lim.streamWindow)
	return -1
}

// callAbandoned frees the entry that a REQUEST had reserved, or that its
// handler refused with the ACK status status (the tracing says why it ended).
func (c *Core) callAbandoned(h wire.Header, status int) {
	if e := c.findServed(h.CallID); e != nil && e.state != ssReplying {
		if e.state == ssHandling {
			c.servedDone(e, completionStatus(status))
		}
		e.free()
	}
}

// deliverRequest hands a REQUEST to the handler (spec.md section 7.3).
func (c *Core) deliverRequest(ch int, h *wire.Header, payload []byte, now uint64) int {
	e := c.findServed(h.CallID)
	if e == nil || e.state != ssReserved {
		return ackBusy
	}
	e.state, e.channel = ssHandling, ch
	e.timerAt = plus(now, uint64(h.DeadlineMs))
	if c.tr.t != nil { // the hand-over is the begin of the handler, also when the layer above runs it elsewhere
		c.traceHandler(trace.HandlerBegin, uint8(ch), wire.KindRequest, h, nil)
	}
	err := c.rep.request(Request{Channel: ch, ID: h.ID, CallID: h.CallID, DeadlineMs: h.DeadlineMs, Payload: payload})
	if c.tr.t != nil && (!c.tr.above || err != nil) { // else the layer above reports the end (TraceHandler)
		c.traceHandler(trace.HandlerEnd, uint8(ch), wire.KindRequest, h, err)
	}
	if e.state == ssReplying {
		if err != nil {
			c.ctr[HandlerBadResult]++
		}
		return ackOK
	}
	return c.handlerStatus(err)
}

// onCancel is the delivery of a CANCEL at the callee.
func (c *Core) onCancel(callID int) int {
	if e := c.findServed(callID); e != nil && e.state == ssHandling {
		c.stopServedStream(e)
		c.servedDone(e, StatusCancelled)
		e.free()
		c.rep.event(EventCallCancelled, int32(callID), 0)
	}
	return ackOK
}

// replyCall answers a served call (spec.md section 7.4).
func (c *Core) replyCall(callID, status int, payload []byte) error {
	e := c.findServed(callID)
	switch {
	case status < 0 || status > 16:
		return ErrInvalidArgument
	case e == nil || e.state != ssHandling:
		return ErrNotFound
	}
	if err := c.reject(noID, payload); err != nil {
		return err
	}
	if c.positionTaken(e.channel) || !c.hasFreeTx() {
		c.blocked()
		return ErrWouldBlock
	}
	m := c.takeTx()
	m.channel, m.kind, m.acked, m.hasHdr = uint8(e.channel), wire.KindReply, true, true
	m.hdr = wire.Header{CallID: callID, Status: uint8(status)}
	m.owner, m.ref = ownReply, e.idx
	m.load(payload)
	e.reply, e.state, e.stream.grantWait, e.timerAt = m, ssReplying, false, never
	if c.tr.t != nil {
		c.traceSent(trace.ReplyQueued, m, 0, status, len(payload), 0)
	}
	c.accept(m)
	return nil
}

// servedExpired is the deadline of a served call.
func (c *Core) servedExpired(i int) {
	e := &c.calls.served[i]
	e.timerAt = never
	if e.state == ssFree {
		return
	}
	id := e.callID
	c.ctr[CallsExpired]++
	c.stopServedStream(e)
	c.servedDone(e, StatusDeadlineExceeded)
	e.free()
	c.rep.event(EventCallExpired, int32(id), 0)
}
