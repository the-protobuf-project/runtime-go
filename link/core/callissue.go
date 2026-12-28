package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// reject is the local rejection of a send that names an id (spec.md section
// 6.7): NOT_OPEN, UNKNOWN_ID, TOO_LARGE, NO_CODEC, in this order. noID says
// that the message names no id.
func (c *Core) reject(id int, payload []byte) error {
	limit := min(c.s.peer.maxMessage, c.lim.maxMessage)
	switch {
	case c.s.state != StateOpen:
		return ErrNotOpen
	case id != noID && (id < firstID || id >= firstID+c.s.agreedNames):
		return ErrUnknownID
	case len(payload) > limit:
		return ErrTooLarge
	case len(payload) > 0 && c.s.txCodec < 0:
		return ErrNoCodec
	}
	return nil
}

// issueCall starts a call (spec.md section 7.4).
func (c *Core) issueCall(channel, id, deadlineMs int, payload []byte, now uint64) (int, error) {
	if channel < 1 || channel >= c.lim.channels || deadlineMs < 1 || deadlineMs > maxDeadlineMs {
		return 0, ErrInvalidArgument
	}
	if err := c.reject(id, payload); err != nil {
		return 0, err
	}
	idx := -1
	for i := range c.calls.issued {
		if c.calls.issued[i].state == csFree {
			idx = i
			break
		}
	}
	if idx < 0 || c.positionTaken(channel) || !c.hasFreeTx() {
		c.blocked()
		return 0, ErrWouldBlock
	}
	e := &c.calls.issued[idx]
	callID := c.nextCallID()
	m := c.takeTx()
	m.channel, m.kind, m.acked, m.hasHdr = uint8(channel), wire.KindRequest, true, true
	m.hdr = wire.Header{ID: id, CallID: callID, DeadlineMs: deadlineMs}
	m.owner, m.ref = ownRequest, idx
	m.load(payload)
	e.stream.start(c.s.peer.streamWindow, c.lim.streamWindow)
	e.state, e.callID, e.channel, e.request = csIssued, callID, channel, m
	e.deadlineAt = plus(now, uint64(deadlineMs))
	e.timerAt = e.deadlineAt
	c.accept(m)
	return callID, nil
}

// cancelCall completes a call with CANCELLED (spec.md section 7.4).
func (c *Core) cancelCall(callID int) error {
	e := c.findIssued(callID)
	switch {
	case e == nil || e.state == csReplied:
		return ErrNotFound
	case e.state == csCancelling:
		return nil
	}
	c.terminate(e, StatusCancelled)
	return nil
}

// onReply is the delivery of a REPLY at the caller.
func (c *Core) onReply(h *wire.Header, payload []byte) int {
	e := c.openIssued(h.CallID)
	if e == nil {
		return ackOK
	}
	status := replyStatus(h.Status)
	c.holdCan()
	inFlight := c.stopStreams(e)
	if e.state == csIssued || inFlight {
		e.state, e.timerAt = csReplied, never
		c.callDone(e, status)
		c.rep.result(Completion{CallID: e.callID, Channel: e.channel, Status: status, Payload: payload})
	} else {
		c.finishCall(e, status, payload)
	}
	c.releaseCan()
	return ackOK
}

// finishCall frees the entry, reports the completion and CAN_SEND.
func (c *Core) finishCall(e *issuedEntry, status Status, payload []byte) {
	comp := Completion{CallID: e.callID, Channel: e.channel, Status: status, Payload: payload}
	c.callDone(e, status)
	e.free()
	c.rep.result(comp)
	c.freed()
}

// issuedExpired is the deadline of an issued call.
func (c *Core) issuedExpired(i int) {
	e := &c.calls.issued[i]
	e.timerAt = never
	if e.state != csFree {
		c.ctr[CallsExpired]++
		c.terminate(e, StatusDeadlineExceeded)
	}
}

// terminate ends a call locally and cancels it as spec.md section 7.4 says.
func (c *Core) terminate(e *issuedEntry, status Status) {
	wasWaiting := e.state == csWaiting
	request := e.request
	e.state, e.timerAt = csCancelling, never
	comp := Completion{CallID: e.callID, Channel: e.channel, Status: status}
	c.callDone(e, status)
	c.holdCan()
	if wasWaiting {
		c.enqueueCancel(e)
		c.stopStreams(e)
		c.rep.result(comp)
	} else {
		c.stopStreams(e)
		c.rep.result(comp)
		if request != nil && c.isUntaken(request) {
			e.free()
			c.dropUntaken(request)
		}
	}
	c.releaseCan()
}

// enqueueCancel builds the CANCEL of an entry: it takes the position when it
// is free, else it waits for it (spec.md section 7.4).
func (c *Core) enqueueCancel(e *issuedEntry) {
	idx := e.idx
	m := &e.cancelMsg
	*m = txMsg{channel: uint8(e.channel), kind: wire.KindCancel, acked: true, hasHdr: true,
		hdr: wire.Header{CallID: e.callID}, owner: ownCancel, ref: idx}
	e.cancel = m
	if c.ch.ack[e.channel].m == nil && !c.cancelWaiting(e.channel) {
		c.accept(m)
		return
	}
	c.calls.cancelQ = append(c.calls.cancelQ, idx)
}

func (c *Core) cancelWaiting(ch int) bool {
	for _, i := range c.calls.cancelQ {
		if c.calls.issued[i].channel == ch {
			return true
		}
	}
	return false
}
