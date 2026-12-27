package core

import (
	"fmt"
	"strings"
)

// Dump describes the state that decides whether the core can still move, for
// the report of a test that found a stall: the session, the next timer, the CAN_SEND
// flag, the transmit slots, the message in flight on each channel and the open call
// entries with the counters of their streams. It changes nothing and is not
// part of the interface that the C core mirrors.
func (c *Core) Dump() string {
	var b strings.Builder
	free := 0
	for i := range c.ch.tx {
		if !c.ch.tx[i].inUse {
			free++
		}
	}
	next := "none"
	if d := c.nextDeadline(); d != NoDeadline {
		next = fmt.Sprint(d)
	}
	fmt.Fprintf(&b, "core: state=%s now=%d next_deadline=%s can_flag=%t can_owed=%t can_holds=%d tx_free=%d/%d cancel_queue=%v\n",
		c.s.state, c.lastNow, next, c.ch.canFlag, c.ch.canOwed, c.ch.canHolds, free, len(c.ch.tx), c.calls.cancelQ)
	for i := range c.ch.ack {
		a, r := &c.ch.ack[i], &c.ch.rx[i]
		if a.m == nil && !r.finalPending && r.progressOffset == 0 {
			continue
		}
		fmt.Fprintf(&b, "  channel %d: ", i)
		if a.m != nil {
			fmt.Fprintf(&b, "in flight kind=%d owner=%d seq=%d phase=%d sends=%d retries=%d retransmit_at=%s resend_at=%s; ",
				a.m.kind, a.m.owner, a.seq, a.phase, a.sends, a.retries, at(a.retransmitAt), at(a.resendAt))
		}
		fmt.Fprintf(&b, "rx expected=%d final_ack_pending=%t progress_offset=%d\n", r.expected, r.finalPending, r.progressOffset)
	}
	for i := range c.calls.issued {
		if e := &c.calls.issued[i]; e.state != csFree {
			fmt.Fprintf(&b, "  issued %d: call=%d channel=%d state=%d request_out=%t cancel_out=%t timer=%s stream=%s\n",
				i, e.callID, e.channel, e.state, e.request != nil, e.cancel != nil, at(e.timerAt), e.stream.describe())
		}
	}
	for i := range c.calls.served {
		if e := &c.calls.served[i]; e.state != ssFree {
			fmt.Fprintf(&b, "  served %d: call=%d channel=%d state=%d reply_out=%t timer=%s stream=%s\n",
				i, e.callID, e.channel, e.state, e.reply != nil, at(e.timerAt), e.stream.describe())
		}
	}
	return b.String()
}

func at(t uint64) string {
	if t == never {
		return "never"
	}
	return fmt.Sprint(t)
}

// describe writes the counters of both ends of a stream (spec.md section 7.7).
func (s *streamState) describe() string {
	return fmt.Sprintf("{send: sent=%d limit=%d ended=%t end_wait=%t | recv: received=%d consumed=%d granted=%d grant_wait=%t | out=%t}",
		s.sent, s.limit, s.ended, s.endWait, s.received, s.consumed, s.granted, s.grantWait, s.out != nil)
}
