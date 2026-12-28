package core

// Every call below returns [ErrBadState] while the hook of the call tracing runs.

// Publish queues a publish on channel (1..Channels-1) with topic id (32 and
// above). An acknowledged one reports its final status through OnResult with
// call id 0. The payload is copied. The local results are those of spec.md
// section 6.7, in its order.
func (c *Core) Publish(channel, id int, acknowledged bool, payload []byte, nowMs uint64) error {
	if c.tr.in {
		return ErrBadState
	}
	_, outer := c.begin(nowMs)
	err := c.publish(channel, id, acknowledged, payload)
	c.end(outer)
	return err
}

// Call starts a call. deadlineMs is relative, 1..2097151, counted from now. The
// call ends with OnResult; on success the call id is returned, else 0.
func (c *Core) Call(channel, id, deadlineMs int, payload []byte, nowMs uint64) (int, error) {
	if c.tr.in {
		return 0, ErrBadState
	}
	now, outer := c.begin(nowMs)
	callID, err := c.issueCall(channel, id, deadlineMs, payload, now)
	c.end(outer)
	return callID, err
}

// Cancel completes the call at once with CANCELLED (reported inside the call)
// and sends a CANCEL when spec.md section 7.4 says one is needed. It returns
// [ErrNotFound] for a call that never existed, was completed or was freed.
func (c *Core) Cancel(callID int, nowMs uint64) error {
	if c.tr.in {
		return ErrBadState
	}
	_, outer := c.begin(nowMs)
	err := c.cancelCall(callID)
	c.end(outer)
	return err
}

// Reply answers a served call; status is 0..16 ([ErrInvalidArgument]
// otherwise), payload the response when 0, else optional detail. A reply made
// before this side is OPEN returns [ErrNotOpen] and keeps the call.
func (c *Core) Reply(callID, status int, payload []byte, nowMs uint64) error {
	if c.tr.in {
		return ErrBadState
	}
	_, outer := c.begin(nowMs)
	err := c.replyCall(callID, status, payload)
	c.end(outer)
	return err
}

// Ping sends a PING on channel 0, allowed in ESTABLISHED and OPEN. Its end is
// reported through OnResult with call id 0.
func (c *Core) Ping(nowMs uint64) error {
	if c.tr.in {
		return ErrBadState
	}
	_, outer := c.begin(nowMs)
	err := c.ping()
	c.end(outer)
	return err
}

// Close closes the session locally with a reason of 0..255 (spec.md section
// 8.5). It returns nil in every state; the CLOSE is the next unit PollSend
// returns, and the state reported is CLOSED at once.
func (c *Core) Close(reason int, nowMs uint64) error {
	if _, err := c.enter(nowMs); err != nil {
		return err
	}
	defer c.rep.rethrow()
	if reason < 0 || reason > 255 {
		return ErrInvalidArgument
	}
	c.closeLocal(reason)
	return nil
}

// Item sends the next ITEM of the request stream of an issued call. The local
// results are those of spec.md section 6.7, in its order, with ErrWouldBlock
// when there is no credit.
func (c *Core) Item(callID int, payload []byte, nowMs uint64) error {
	if c.tr.in {
		return ErrBadState
	}
	_, outer := c.begin(nowMs)
	err := c.item(callID, payload)
	c.end(outer)
	return err
}

// End closes the request stream of an issued call with one END, behind the
// last ITEM. A second END is [ErrInvalidArgument].
func (c *Core) End(callID int, nowMs uint64) error {
	if c.tr.in {
		return ErrBadState
	}
	_, outer := c.begin(nowMs)
	err := c.endStream(callID)
	c.end(outer)
	return err
}

// RItem sends the next RITEM of the reply stream of a served call. The callee
// ends the stream with Reply (status 0, no payload).
func (c *Core) RItem(callID int, payload []byte, nowMs uint64) error {
	if c.tr.in {
		return ErrBadState
	}
	_, outer := c.begin(nowMs)
	err := c.ritem(callID, payload)
	c.end(outer)
	return err
}

// Consume says the application took n items of the incoming stream of a call:
// the RITEMs at the Caller, the ITEMs at the Callee. Delivery never consumes
// (spec.md section 7.7 rule 2); a GRANT or RGRANT is built when enough credit
// is free.
func (c *Core) Consume(side Side, callID, n int, nowMs uint64) error {
	if c.tr.in {
		return ErrBadState
	}
	_, outer := c.begin(nowMs)
	err := c.consumeItems(side, callID, n)
	c.end(outer)
	return err
}
