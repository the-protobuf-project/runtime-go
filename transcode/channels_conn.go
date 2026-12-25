package transcode

// channels_conn.go is a connection of channels (protocol 6.5): it reads the
// frames, tells which channel each is for, and never waits for a handler. Each
// channel runs the session of websocket_session.go, the one a socket of its own
// runs, so that a call behaves the same on both.

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// chanConn is one connection of channels.
type chanConn struct {
	h    *Handler
	conn *ws.Conn
	up   upgrade

	// base is the upgrade request as middleware sees it, without the
	// Sec-WebSocket headers and with the bearer token as Authorization; each
	// channel takes a copy with its own metadata laid over.
	base *http.Request

	// ctx ends when the connection does, and wakes whatever waits on it.
	ctx  context.Context
	stop context.CancelFunc

	maxChannels int
	limit       int64
	idleAfter   time.Duration

	// buffered is the bytes of messages received and not yet taken by a
	// handler, over every channel.
	buffered atomic.Int64

	// last is the highest channel number opened; only the reader touches it.
	last uint32

	mu      sync.Mutex
	chans   map[uint32]*channel
	closing bool
	idle    *time.Timer
	idleGen int

	// runners counts the goroutines of channels, and statuses the channels whose
	// status is not yet written, which a shutdown waits for before its Close.
	runners  sync.WaitGroup
	statuses sync.WaitGroup
}

// newChanConn prepares a connection; its socket is set once the 101 is sent.
func (h *Handler) newChanConn(r *http.Request, up upgrade, config ws.Config) *chanConn {
	o := h.options.WebSocket
	c := &chanConn{
		h: h, up: up, base: socketRequest(r, up.bearer), chans: map[uint32]*channel{},
		maxChannels: o.MaxChannels, limit: o.ChannelBuffer, idleAfter: config.IdleTimeout,
	}
	if c.maxChannels <= 0 {
		c.maxChannels = defaultMaxChannels
	}
	if c.limit <= 0 {
		c.limit = defaultChannelBuffer
	}
	// Detached from the request for the reason a socket's call is (see
	// newSession): the connection reports its own end.
	c.ctx, c.stop = context.WithCancel(context.WithoutCancel(r.Context()))
	return c
}

// run serves the connection until it ends, then ends every call on it.
func (c *chanConn) run() {
	c.mu.Lock()
	c.armIdle()
	c.mu.Unlock()

	code, reason := c.serve()

	c.mu.Lock()
	c.closing = true
	c.disarmIdle()
	open := c.snapshot()
	c.mu.Unlock()
	for _, ch := range open {
		ch.s.end(finish{abort: true, code: code, reason: reason})
	}
	c.conn.Abort(code, reason)
	c.stop()
	c.runners.Wait()
}

// serve reads frames until the connection ends or a frame ends it, and returns
// the Close that answers.
func (c *chanConn) serve() (int, string) {
	for {
		m, err := c.conn.Recv(c.ctx)
		if err != nil {
			return abortFor(err)
		}
		if code, reason := c.handle(m); code != 0 {
			return code, reason
		}
	}
}

// handle acts on one message. A non-zero code is the Close that ends the
// connection: 1003 for a binary message, 1002 for a framing error.
func (c *chanConn) handle(m ws.Message) (int, string) {
	if m.Op == ws.OpBinary {
		return ws.CloseUnsupported, "binary message"
	}
	f, ok := parseChannelFrame(m.Data)
	if !ok {
		return ws.CloseProtocol, "not a frame of a channel"
	}
	if f.key == keyOpen {
		return c.open(f)
	}
	c.mu.Lock()
	ch := c.chans[f.n]
	c.mu.Unlock()
	if ch == nil {
		if f.n > c.last {
			return ws.CloseProtocol, "channel was never opened"
		}
		return 0, "" // It has ended: the client may have sent this before its status.
	}
	switch f.key {
	case keyMessage:
		ch.deliver(f.value)
	case keyEnd:
		ch.clientEnd()
	case keyCancel:
		ch.cancel()
	case keyCredit:
		ch.addCredit(f.value)
	}
	return 0, ""
}

// snapshot lists the open channels. The caller holds c.mu.
func (c *chanConn) snapshot() []*channel {
	list := make([]*channel, 0, len(c.chans))
	for _, ch := range c.chans {
		list = append(list, ch)
	}
	return list
}

// release forgets a channel whose handler has returned, which frees its slot
// (protocol 6.5.6), and starts the idle timer when it was the last.
func (c *chanConn) release(ch *channel) {
	ch.dropQueue()
	c.mu.Lock()
	delete(c.chans, ch.n)
	if len(c.chans) == 0 && !c.closing {
		c.armIdle()
	}
	c.mu.Unlock()
}
