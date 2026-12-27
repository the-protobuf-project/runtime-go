package core

// HasCredit says whether the outgoing stream of an open call has credit for one
// more item (spec.md section 7.7 rule 1): the ITEMs of an issued call for the
// Caller, the RITEMs of a served call for the Callee. A call that is not open at
// that side has none. A layer uses it to tell a send refused for want of credit,
// which only a grant of the peer frees, from one refused for want of the channel
// or a slot. It changes nothing.
func (c *Core) HasCredit(side Side, callID int) bool {
	if side == Caller {
		e := c.openIssued(callID)
		return e != nil && e.stream.hasCredit()
	}
	e := c.handling(callID)
	return e != nil && e.stream.hasCredit()
}
