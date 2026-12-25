package transcode

// channels_close.go is how a connection of channels ends other than by a frame:
// idleness, and the shutdown of the server (protocol 6.5.5).

import (
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// armIdle starts the idle timer: no channel has been open for the idle timeout
// when it fires. The caller holds c.mu.
func (c *chanConn) armIdle() {
	c.disarmIdle()
	if c.idleAfter <= 0 {
		return
	}
	gen := c.idleGen
	c.idle = time.AfterFunc(c.idleAfter, func() { c.idleExpired(gen) })
}

// disarmIdle stops the idle timer. A timer that already fired is told apart by
// its generation. The caller holds c.mu.
func (c *chanConn) disarmIdle() {
	c.idleGen++
	if c.idle != nil {
		c.idle.Stop()
		c.idle = nil
	}
}

// idleExpired closes a connection that had no channel open for the idle timeout
// with 1000: nothing was left unfinished (protocol 6.5.5).
func (c *chanConn) idleExpired(gen int) {
	c.mu.Lock()
	quiet := gen == c.idleGen && len(c.chans) == 0 && !c.closing
	c.mu.Unlock()
	if quiet {
		c.conn.Close(ws.CloseNormal, "idle timeout")
	}
}

// onIdle chooses the Close that answers a client that sent no frame for the idle
// timeout: 1000 when no channel was open, since then it left nothing
// unfinished, and 1001 for a silent client (protocol 6.4.10).
func (c *chanConn) onIdle() (int, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.chans) == 0 {
		return ws.CloseNormal, "idle timeout"
	}
	return ws.CloseGoingAway, "idle timeout"
}

// shutdown is [openSocket.shutdown]: every open channel gets UNAVAILABLE, new
// ones are refused the same way, and then the connection closes with 1001.
func (c *chanConn) shutdown() { go c.drain() }

// drain does the work of shutdown. It waits for the statuses to be written, so
// that the Close comes after them.
func (c *chanConn) drain() {
	c.mu.Lock()
	c.closing = true
	c.disarmIdle()
	open := c.snapshot()
	c.mu.Unlock()
	for _, ch := range open {
		ch.s.fail(apierr.ShuttingDown(c.h.domain, ch.method.FullName))
	}
	c.statuses.Wait()
	c.conn.Close(ws.CloseGoingAway, "shutting down")
}

// drop is [openSocket.drop]: the connection goes at once.
func (c *chanConn) drop() { c.conn.Drop() }
