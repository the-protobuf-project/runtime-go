package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// callState is the state of an issued call (spec.md section 14.4).
type callState uint8

const (
	csFree       callState = iota
	csIssued               // the REQUEST is queued or in flight
	csWaiting              // the REQUEST is acknowledged; no REPLY yet
	csReplied              // a REPLY came while a message of the call is in flight
	csCancelling           // cancelled; the CANCEL or the last message is pending
)

// servedState is the state of a served call (spec.md section 14.5).
type servedState uint8

const (
	ssFree servedState = iota
	ssReserved
	ssHandling
	ssReplying
)

// issuedEntry is an entry of the table of issued calls.
type issuedEntry struct {
	idx        int
	state      callState
	callID     int
	channel    int
	request    *txMsg
	cancel     *txMsg
	cancelMsg  txMsg
	outMsg     txMsg // the END or RGRANT built from this entry
	deadlineAt uint64
	timerAt    uint64
	stream     streamState
	retx       int // packets of the REQUEST taken again, kept when the REQUEST ends (tracing)
}

// retransmitted counts the packets of the REQUEST that were taken again.
func (e *issuedEntry) retransmitted() int {
	if e.request != nil {
		return e.request.retx
	}
	return e.retx
}

func (e *issuedEntry) isOpen() bool { return e.state == csIssued || e.state == csWaiting }

func (e *issuedEntry) free() {
	e.state, e.request, e.cancel, e.timerAt, e.retx = csFree, nil, nil, never, 0
	e.stream.reset()
}

// servedEntry is an entry of the table of served calls.
type servedEntry struct {
	idx     int
	state   servedState
	callID  int
	channel int
	reply   *txMsg
	outMsg  txMsg // the GRANT built from this entry
	timerAt uint64
	stream  streamState
}

func (e *servedEntry) free() {
	e.state, e.reply, e.timerAt = ssFree, nil, never
	e.stream.reset()
}

// callLayer holds the two tables of calls and the CANCELs that wait for a position.
type callLayer struct {
	issued  []issuedEntry
	served  []servedEntry
	counter int
	cancelQ []int // indexes of issued entries whose CANCEL waits, oldest first
}

func (c *Core) initCalls() {
	n := c.lim.maxCalls
	c.calls.issued, c.calls.served = make([]issuedEntry, n), make([]servedEntry, n)
	c.calls.cancelQ = make([]int, 0, n)
	c.calls.counter = 1
	for i := range c.calls.issued {
		c.calls.issued[i].idx, c.calls.issued[i].timerAt = i, never
		c.calls.served[i].idx, c.calls.served[i].timerAt = i, never
	}
}

func (c *Core) findIssued(id int) *issuedEntry {
	for i := range c.calls.issued {
		if e := &c.calls.issued[i]; e.state != csFree && e.callID == id {
			return e
		}
	}
	return nil
}

func (c *Core) openIssued(id int) *issuedEntry {
	if e := c.findIssued(id); e != nil && e.isOpen() {
		return e
	}
	return nil
}

func (c *Core) findServed(id int) *servedEntry {
	for i := range c.calls.served {
		if e := &c.calls.served[i]; e.state != ssFree && e.callID == id {
			return e
		}
	}
	return nil
}

func (c *Core) handling(id int) *servedEntry {
	if e := c.findServed(id); e != nil && e.state == ssHandling {
		return e
	}
	return nil
}

// nextCallID numbers calls from 1, skipping 0 and every id still in the table.
func (c *Core) nextCallID() int {
	next := func(id int) int {
		if id >= maxCallID {
			return 1
		}
		return id + 1
	}
	id := c.calls.counter
	for c.findIssued(id) != nil {
		id = next(id)
	}
	c.calls.counter = next(id)
	return id
}

// callsEnded clears both tables; the open calls fail with UNAVAILABLE.
func (c *Core) callsEnded() {
	for i := range c.calls.issued {
		if e := &c.calls.issued[i]; e.isOpen() {
			c.callDone(e, StatusUnavailable)
			c.rep.result(Completion{CallID: e.callID, Channel: e.channel, Status: StatusUnavailable})
		}
	}
	for i := range c.calls.served {
		if e := &c.calls.served[i]; e.state == ssHandling || e.state == ssReplying {
			c.servedDone(e, StatusUnavailable)
		}
	}
	for i := range c.calls.issued {
		c.calls.issued[i].free()
	}
	for i := range c.calls.served {
		c.calls.served[i].free()
	}
	c.calls.counter = 1
	c.calls.cancelQ = c.calls.cancelQ[:0]
}

// callDeliver hands a complete call message to its table (spec.md section 7.3).
func (c *Core) callDeliver(ch, kind uint8, h *wire.Header, payload []byte, now uint64) int {
	switch kind {
	case wire.KindRequest:
		return c.deliverRequest(int(ch), h, payload, now)
	case wire.KindReply:
		return c.onReply(h, payload)
	case wire.KindCancel:
		return c.onCancel(h.CallID)
	case wire.KindItem, wire.KindEnd, wire.KindRItem, wire.KindGrant, wire.KindRGrant:
		return c.deliverStream(int(ch), kind, h, payload)
	}
	return ackUnsupported
}
