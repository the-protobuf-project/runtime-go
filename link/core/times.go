package core

// never marks a time that has not happened and a timer that is not running.
const never = NoDeadline

// plus adds b to a and stops one short of "never".
func plus(a, b uint64) uint64 {
	if a > never-1-b {
		return never - 1
	}
	return a + b
}

// elapsed reports whether span ms have passed since since (or since never).
func elapsed(since, now, span uint64) bool {
	return since == never || now-since >= span
}

// The kinds of timers, in the order in which timers that are due at the same
// time run (section 1).
const (
	timerHello = iota
	timerAck
	timerBusy
	timerReassembly
	timerSetup
	timerDeadline
)

// timerRef names one timer: its kind and the index inside its kind.
type timerRef struct {
	kind, idx int
}

// timerSweep visits the timers in firing order. For each one it calls visit with
// its reference and deadline; visit returns false to stop.
func (c *Core) timerSweep(visit func(timerRef, uint64) bool) {
	if !visit(timerRef{timerHello, 0}, c.hello.deadline) {
		return
	}
	for i := range c.ch.ack {
		if !visit(timerRef{timerAck, i}, c.ch.ack[i].retransmitAt) {
			return
		}
	}
	for i := range c.ch.ack {
		if !visit(timerRef{timerBusy, i}, c.ch.ack[i].resendAt) {
			return
		}
	}
	for i := range c.ch.slots {
		if !visit(timerRef{timerReassembly, i}, c.ch.slots[i].deadline) {
			return
		}
	}
	if !visit(timerRef{timerSetup, 0}, c.setupAt) {
		return
	}
	for i := range c.calls.issued {
		if !visit(timerRef{timerDeadline, i}, c.calls.issued[i].timerAt) {
			return
		}
	}
	for i := range c.calls.served {
		if !visit(timerRef{timerDeadline, len(c.calls.issued) + i}, c.calls.served[i].timerAt) {
			return
		}
	}
}

// nextDeadline returns the earliest deadline of any timer, or never.
func (c *Core) nextDeadline() uint64 {
	best := never
	c.timerSweep(func(_ timerRef, d uint64) bool {
		best = min(best, d)
		return true
	})
	return best
}

// runDue runs the timers that are due at now, earliest first, until none is.
func (c *Core) runDue(now uint64) {
	for guard := 0; guard < 1<<20; guard++ {
		var best timerRef
		bestAt := never
		c.timerSweep(func(r timerRef, d uint64) bool {
			if d != never && d <= now && d < bestAt {
				best, bestAt = r, d
			}
			return true
		})
		if bestAt == never {
			return
		}
		c.fire(best, now)
	}
}

// fire runs one timer.
func (c *Core) fire(r timerRef, now uint64) {
	switch r.kind {
	case timerHello:
		c.hello.fire()
	case timerAck:
		c.ackTimeout(r.idx)
	case timerBusy:
		c.busyResend(r.idx)
	case timerReassembly:
		c.slotTimeout(r.idx)
	case timerSetup:
		c.setupAt = never
		c.lose(LostSetupTimeout)
	case timerDeadline:
		if r.idx < len(c.calls.issued) {
			c.issuedExpired(r.idx)
		} else {
			c.servedExpired(r.idx - len(c.calls.issued))
		}
	}
}
