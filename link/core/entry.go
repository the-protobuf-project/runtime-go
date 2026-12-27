package core

func (c *Core) growScratch() {
	if n := c.bind.mtu + crcSize + 32; cap(c.pkt) < n {
		c.pkt, c.body = make([]byte, 0, n), make([]byte, 0, n)
	}
	if n := c.bind.mtu + crcSize + sealOverhead + 32; c.sec.required && cap(c.sec.sealBuf) < n {
		c.sec.sealBuf = make([]byte, 0, n)
	}
}

// enter starts a transport entry point: it refuses a call from a callback,
// takes the time and runs the timers that are due.
func (c *Core) enter(nowMs uint64) (uint64, error) {
	if c.rep.inCallback() {
		return 0, ErrBadState
	}
	c.lastNow = max(c.lastNow, nowMs)
	c.runDue(c.lastNow)
	return c.lastNow, nil
}

// begin starts an application entry point; outer says whether it runs outside
// every callback, in which case timers ran and a panic of a callback is raised
// again by end.
func (c *Core) begin(nowMs uint64) (now uint64, outer bool) {
	c.lastNow = max(c.lastNow, nowMs)
	outer = !c.rep.inCallback()
	if outer {
		c.runDue(c.lastNow)
	}
	return c.lastNow, outer
}

func (c *Core) end(outer bool) {
	if outer {
		c.rep.rethrow()
	}
}
