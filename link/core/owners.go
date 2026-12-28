package core

// byOwner finds the entry a call message belongs to; nil when it is gone.
func (c *Core) issuedOf(m *txMsg) *issuedEntry {
	if m.ref < len(c.calls.issued) {
		if e := &c.calls.issued[m.ref]; e.state != csFree {
			return e
		}
	}
	return nil
}

func (c *Core) servedOf(m *txMsg) *servedEntry {
	if m.ref < len(c.calls.served) {
		if e := &c.calls.served[m.ref]; e.state != ssFree {
			return e
		}
	}
	return nil
}

// beforeFirst runs just before the first packet of a message is made.
func (c *Core) beforeFirst(m *txMsg, now uint64) {
	switch m.owner {
	case ownRequest:
		if e := c.issuedOf(m); e != nil && e.request == m {
			m.hdr.DeadlineMs = 1
			if e.deadlineAt > now {
				m.hdr.DeadlineMs = int(min(e.deadlineAt-now, maxDeadlineMs))
			}
		}
	case ownRGrant:
		if e := c.issuedOf(m); e != nil && e.stream.out == m {
			m.hdr.Limit = e.stream.buildGrant(c.lim.streamWindow)
		}
	case ownGrant:
		if e := c.servedOf(m); e != nil && e.stream.out == m {
			m.hdr.Limit = e.stream.buildGrant(c.lim.streamWindow)
		}
	}
}

// resendOnBusy says whether a BUSY for m is answered by a resend (section 6.6).
func (c *Core) resendOnBusy(m *txMsg) bool {
	switch m.owner {
	case ownRequest:
		e := c.issuedOf(m)
		return e != nil && e.request == m && e.state == csIssued
	case ownItem, ownEnd, ownRGrant:
		e := c.issuedOf(m)
		return e != nil && e.stream.out == m && e.isOpen()
	case ownRItem, ownGrant:
		e := c.servedOf(m)
		return e != nil && e.stream.out == m && e.state == ssHandling
	}
	return true
}

// finished is the end of a message: the status of its final ACK, or the loss
// of the session.
func (c *Core) finished(m *txMsg, outcome int) {
	switch m.owner {
	case ownRequest:
		if e := c.issuedOf(m); e != nil && e.request == m && outcome != outcomeLost {
			e.retx, e.request = m.retx, nil
			c.requestEnded(e, outcome)
		}
	case ownReply:
		if e := c.servedOf(m); e != nil && e.reply == m && outcome != outcomeLost {
			c.servedDone(e, completionStatus(outcome))
			e.free()
		}
	case ownCancel:
		if e := c.issuedOf(m); e != nil && e.cancel == m && outcome != outcomeLost {
			e.free()
		}
	case ownItem, ownEnd, ownRGrant:
		c.callerStreamEnded(m, outcome)
	case ownRItem, ownGrant:
		if e := c.servedOf(m); e != nil && e.stream.out == m {
			e.stream.out = nil
			if outcome != outcomeLost && outcome != ackOK {
				c.rep.event(EventStreamFailed, int32(e.callID), int32(completionStatus(outcome)))
			}
		}
	default:
		c.controlFinished(m, outcome)
	}
}

func (c *Core) requestEnded(e *issuedEntry, outcome int) {
	ok := outcome == ackOK
	switch e.state {
	case csIssued:
		if ok {
			e.state = csWaiting
		} else {
			c.finishCall(e, completionStatus(outcome), nil)
		}
	case csCancelling:
		if ok {
			c.enqueueCancel(e)
		} else {
			e.free()
		}
	case csReplied:
		e.free()
	}
}

func (c *Core) callerStreamEnded(m *txMsg, outcome int) {
	e := c.issuedOf(m)
	if e == nil || e.stream.out != m {
		return
	}
	e.stream.out = nil
	switch {
	case outcome == outcomeLost:
	case e.state == csReplied:
		e.free()
	case e.isOpen() && outcome != ackOK:
		c.terminate(e, completionStatus(outcome))
	}
}
