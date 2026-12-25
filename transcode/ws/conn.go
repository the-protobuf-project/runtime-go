package ws

// conn.go is a connection: its bounds, its goroutines, and the calls the
// transcoder makes on it.

import (
	"bufio"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Config sets the bounds of a connection. A zero duration turns that timer off.
type Config struct {
	// MaxMessage is the largest data message accepted, in bytes (default 4 MiB).
	MaxMessage int64

	// PingInterval is how often the server sends a Ping.
	PingInterval time.Duration

	// IdleTimeout is how long the client may send no frame.
	IdleTimeout time.Duration

	// WriteTimeout is how long one write may take. It is also the window the
	// closing handshake is given.
	WriteTimeout time.Duration

	// SendQueue is the number of outgoing data frames that may wait (default 16).
	SendQueue int

	// RecvBuffer is the number of incoming messages that may wait (default 8).
	RecvBuffer int

	// Shared says that many calls send on this connection, as channels do. The
	// writer then gathers what several of them send into one write.
	Shared bool

	// OnIdle, when set, chooses the Close that answers an idle timeout instead
	// of 1001. It runs on the reader's goroutine and must not block.
	OnIdle func() (code int, reason string)
}

// out is one frame queued for the writer.
type out struct {
	b          []byte
	closeFrame bool
}

// Conn is the server side of an upgraded connection.
type Conn struct {
	nc  net.Conn
	br  *bufio.Reader
	cfg Config

	inbox chan Message // assembled messages, bounded: the receive buffer
	data  chan out     // data frames and a graceful Close, bounded: the send queue
	ctrl  chan out     // pongs, pings and a priority Close, ahead of data

	quit     chan struct{} // closed when the connection is torn down
	quitOnce sync.Once

	closing       atomic.Bool   // a Close frame is queued or sent
	closingCh     chan struct{} // closed when closing is set
	closeDeadline atomic.Int64  // unix nanoseconds the peer's Close is awaited until

	wdone chan struct{} // the writer has ended
	dead  chan struct{} // the reader has ended; readErr is set
	rdone chan struct{} // the reader has ended, drained included

	readErr error
}

// New starts a connection over a hijacked net.Conn and the reader that holds
// what it already buffered.
func New(nc net.Conn, br *bufio.Reader, cfg Config) *Conn {
	if cfg.MaxMessage <= 0 {
		cfg.MaxMessage = 4 << 20
	}
	if cfg.SendQueue <= 0 {
		cfg.SendQueue = 16
	}
	if cfg.RecvBuffer <= 0 {
		cfg.RecvBuffer = 8
	}
	c := &Conn{
		nc: nc, br: br, cfg: cfg,
		inbox:     make(chan Message, cfg.RecvBuffer),
		data:      make(chan out, cfg.SendQueue),
		ctrl:      make(chan out, 16),
		quit:      make(chan struct{}),
		closingCh: make(chan struct{}),
		wdone:     make(chan struct{}),
		dead:      make(chan struct{}),
		rdone:     make(chan struct{}),
	}
	go c.readLoop()
	go c.writeLoop()
	if cfg.PingInterval > 0 {
		go c.pingLoop()
	}
	return c
}

// Recv returns the next data message. It fails with the way the reading side
// ended once it has: a [*CloseError] for the client's Close, a
// [*ProtocolError], [ErrIdle], or the transport's error.
func (c *Conn) Recv(ctx context.Context) (Message, error) {
	select {
	case <-c.dead:
		return Message{}, c.readErr
	default:
	}
	select {
	case m := <-c.inbox:
		return m, nil
	case <-c.dead:
		return Message{}, c.readErr
	case <-ctx.Done():
		return Message{}, ctx.Err()
	}
}

// Dead is closed when the reading side has ended, for any reason.
func (c *Conn) Dead() <-chan struct{} { return c.dead }

// Err is how the reading side ended; valid once [Conn.Dead] is closed.
func (c *Conn) Err() error {
	<-c.dead
	return c.readErr
}

// readLoop assembles messages until the reading side ends, answers the way it
// ended, and then discards what a peer still sends while a Close is awaited.
func (c *Conn) readLoop() {
	defer close(c.rdone)
	err := c.readMessages()
	c.answer(err)
	c.readErr = err
	close(c.dead)
	if _, ok := err.(*ProtocolError); ok || err == ErrIdle { //nolint:errorlint // The values are exactly these.
		c.discard()
	}
}

// readMessages fills the inbox. Once a close has begun it only reads, to find
// the peer's Close.
func (c *Conn) readMessages() error {
	for {
		m, err := c.readMessage()
		if err != nil {
			return err
		}
		if c.closing.Load() {
			continue
		}
		select {
		case c.inbox <- m:
		case <-c.closingCh:
		case <-c.quit:
			return ErrClosed
		}
	}
}

// answer sends the Close that answers how reading ended: the echo of the
// client's, the code of a violation, or 1001 for idleness.
func (c *Conn) answer(err error) {
	switch e := err.(type) { //nolint:errorlint // Only the reader's own values are returned.
	case *CloseError:
		c.queueClose(e.Code, "")
	case *ProtocolError:
		c.queueClose(e.Code, e.Reason)
	default:
		if errors.Is(err, ErrIdle) {
			code, reason := CloseGoingAway, "idle timeout"
			if c.cfg.OnIdle != nil {
				code, reason = c.cfg.OnIdle()
			}
			c.queueClose(code, reason)
		}
	}
}

// discard reads and drops frames until the peer's Close or the end of the
// window, so the Close we sent is read before the connection is closed on it.
func (c *Conn) discard() {
	for {
		c.armRead(maxHeader)
		h, err := readHeader(c.br)
		if err != nil || h.op == OpClose || h.length > uint64(c.cfg.MaxMessage) {
			return
		}
		if _, err := c.br.Discard(int(h.length)); err != nil {
			return
		}
	}
}
