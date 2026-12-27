package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// noID: a send that names no id (a reply, an item).
const noID = -1 << 31

// rejectStream is the local rejection of a send of an item, END or RITEM.
func (c *Core) rejectStream(payload []byte) error {
	limit := min(c.s.peer.maxMessage, c.lim.maxMessage)
	switch {
	case c.s.state != StateOpen:
		return ErrNotOpen
	case c.lim.streamWindow == 0 || c.s.peer.streamWindow == 0:
		return ErrUnsupported
	case len(payload) > limit:
		return ErrTooLarge
	case len(payload) > 0 && c.s.txCodec < 0:
		return ErrNoCodec
	}
	return nil
}

// sendItem queues an ITEM (caller) or RITEM (callee) of a stream.
func (c *Core) sendItem(st *streamState, channel, callID, ref int, kind uint8, o owner, payload []byte) error {
	if !st.hasCredit() || c.positionTaken(channel) || !c.hasFreeTx() {
		c.blocked()
		return ErrWouldBlock
	}
	m := c.takeTx()
	st.sent++
	m.channel, m.kind, m.acked, m.hasHdr = uint8(channel), kind, true, true
	m.hdr, m.owner, m.ref = wire.Header{CallID: callID}, o, ref
	m.load(payload)
	st.out = m
	c.accept(m)
	return nil
}

// Item sends the next ITEM of the request stream of an issued call.
func (c *Core) item(callID int, payload []byte) error {
	e := c.openIssued(callID)
	switch {
	case e == nil:
		return ErrNotFound
	case e.stream.ended:
		return ErrInvalidArgument
	}
	if err := c.rejectStream(payload); err != nil {
		return err
	}
	return c.sendItem(&e.stream, e.channel, callID, e.idx, wire.KindItem, ownItem, payload)
}

// endStream closes the request stream with one END behind the last ITEM.
func (c *Core) endStream(callID int) error {
	e := c.openIssued(callID)
	switch {
	case e == nil:
		return ErrNotFound
	case e.stream.ended:
		return ErrInvalidArgument
	}
	if err := c.rejectStream(nil); err != nil {
		return err
	}
	if e.state == csIssued {
		c.blocked() // the REQUEST holds the position (spec.md section 14.4)
		return ErrWouldBlock
	}
	e.stream.ended, e.stream.endWait = true, true
	c.offerPosition(e.channel)
	return nil
}

// ritem sends the next RITEM of the reply stream of a served call.
func (c *Core) ritem(callID int, payload []byte) error {
	e := c.handling(callID)
	if e == nil {
		return ErrNotFound
	}
	if err := c.rejectStream(payload); err != nil {
		return err
	}
	return c.sendItem(&e.stream, e.channel, callID, e.idx, wire.KindRItem, ownRItem, payload)
}

// consumeItems says the application took n items of an incoming stream.
func (c *Core) consumeItems(side Side, callID, n int) error {
	var st *streamState
	var channel int
	if side == Caller {
		if e := c.openIssued(callID); e != nil {
			st, channel = &e.stream, e.channel
		}
	} else if e := c.handling(callID); e != nil {
		st, channel = &e.stream, e.channel
	}
	switch {
	case n <= 0:
		return ErrInvalidArgument
	case st == nil:
		return ErrNotFound
	case n > st.unconsumed():
		return ErrInvalidArgument
	}
	if st.consume(n, c.lim.streamWindow) {
		c.offerPosition(channel)
	}
	return nil
}

// stopStreams drops the messages of a call that have no packet taken; it
// reports whether one is still in flight (spec.md section 7.7).
func (c *Core) stopStreams(e *issuedEntry) bool {
	e.stream.endWait, e.stream.grantWait = false, false
	out := e.stream.out
	if out == nil {
		return false
	}
	if c.isUntaken(out) {
		e.stream.out = nil
		c.dropUntaken(out)
		return false
	}
	return true
}

func (c *Core) stopServedStream(e *servedEntry) {
	e.stream.grantWait = false
	if out := e.stream.out; out != nil && c.isUntaken(out) {
		e.stream.out = nil
		c.dropUntaken(out)
	}
}
