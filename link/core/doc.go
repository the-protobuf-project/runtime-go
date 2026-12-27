// Package core is the Link state machine and nothing else.
//
// It owns no goroutine, reads no clock and does no I/O. A caller drives it
// through three entry points, each given the time in milliseconds:
//
//	c, _ := core.New(cfg, facts, nonces, listener)
//	c.TransportUp(nonce, now)          // the transport is connected
//	c.Receive(unit, now)               // bytes arrived
//	c.Tick(now)                        // time is now
//	n, _ := c.PollSend(buf, now)       // give me the next unit to send
//
// plus the calls of the application (publish, call, cancel, reply, ping,
// close and the streaming calls) and a few reads. Every entry point first runs
// the timers that are due, then does its work, and reports through the
// [Listener] before it returns. That is how the vector runner and the interop
// peer drive it, exactly as the Kotlin and the C cores are driven.
//
// The core is written from spec.md and passes the same test vectors. It is not
// safe for concurrent use: one link has one owner. The program-facing layer in
// the parent package, link, is that owner.
package core
