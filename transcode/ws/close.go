package ws

// close.go is the closing handshake of RFC 6455 7.1.

import "time"

// window is how long each step of closing may take: the write timeout, or five
// seconds when none is set.
func (c *Conn) window() time.Duration {
	if c.cfg.WriteTimeout > 0 {
		return c.cfg.WriteTimeout
	}
	return 5 * time.Second
}

// beginClose marks the connection closing, and reports whether this call was
// the one that did. Only that call may queue the Close frame, so exactly one is
// ever sent.
func (c *Conn) beginClose() bool {
	if !c.closing.CompareAndSwap(false, true) {
		return false
	}
	closeAt := time.Now().Add(2 * c.window())
	c.closeDeadline.Store(closeAt.UnixNano())
	close(c.closingCh)
	_ = c.nc.SetReadDeadline(closeAt) // Wakes a read that waits on an idle client.
	return true
}

// queueClose queues a Close ahead of any data. It is the reader's way of
// answering what it read.
func (c *Conn) queueClose(code int, reason string) {
	if !c.beginClose() {
		return
	}
	f := out{b: AppendFrame(nil, OpClose, closePayload(code, reason)), closeFrame: true}
	select {
	case c.ctrl <- f:
	case <-c.quit:
	case <-c.wdone:
	}
}

// Close sends a Close after the messages already queued, waits no longer than
// the write timeout for the client's Close, then closes the connection. After
// the Close frame no data frame is sent (RFC 6455 5.5.1).
func (c *Conn) Close(code int, reason string) { c.closeWith(code, reason, c.data) }

// Abort is Close for a call that is over whatever is queued: the Close goes
// ahead of it, and what is still queued is dropped.
func (c *Conn) Abort(code int, reason string) { c.closeWith(code, reason, c.ctrl) }

// Drop closes the connection at once, with no Close frame.
func (c *Conn) Drop() { c.fail() }

// closeWith queues the Close on a queue and finishes the handshake.
func (c *Conn) closeWith(code int, reason string, queue chan out) {
	if c.beginClose() {
		f := out{b: AppendFrame(nil, OpClose, closePayload(code, reason)), closeFrame: true}
		timer := time.NewTimer(c.window())
		select {
		case queue <- f:
		case <-c.quit:
		case <-c.wdone:
		case <-timer.C:
		}
		timer.Stop()
	}
	c.await()
}

// await waits for the Close frame to be written and the client's to be read,
// each within the window, and closes the connection.
func (c *Conn) await() {
	defer c.fail()
	timer := time.NewTimer(c.window())
	defer timer.Stop()
	select {
	case <-c.wdone:
	case <-timer.C:
		return
	}
	timer.Reset(c.window())
	select {
	case <-c.rdone:
	case <-timer.C:
	}
}

// fail tears the connection down. Everything that waits on it wakes.
func (c *Conn) fail() {
	c.quitOnce.Do(func() {
		close(c.quit)
		_ = c.nc.Close()
	})
}
