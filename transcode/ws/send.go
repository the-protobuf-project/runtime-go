package ws

// send.go is how data frames reach the bounded send queue.

import "context"

// Send queues one data frame. It waits while the queue is full, which is how a
// slow client slows the handler, and gives up when ctx ends or the connection
// goes.
func (c *Conn) Send(ctx context.Context, op Opcode, payload []byte) error {
	return c.queue(ctx, func() []byte { return AppendFrame(nil, op, payload) })
}

// SendParts is [Conn.Send] for a payload given in pieces, which are joined into
// the frame in one copy. A transcoder that wraps a message in an envelope uses
// it so that the message is copied once and not twice.
//
// Waiting senders are served in the order they arrived: the queue is a channel,
// whose blocked senders are woken first come first served. That is the
// turn-taking between callers that protocol 6.5.4 asks for.
func (c *Conn) SendParts(ctx context.Context, op Opcode, parts ...[]byte) error {
	return c.queue(ctx, func() []byte { return AppendFrameParts(nil, op, parts...) })
}

// queue builds a frame, only once the connection is known to be open, and puts
// it on the send queue.
func (c *Conn) queue(ctx context.Context, build func() []byte) error {
	if c.closing.Load() {
		return ErrClosed
	}
	// A queue with room must not win against a connection that is gone.
	select {
	case <-c.quit:
		return ErrClosed
	case <-c.wdone:
		return ErrClosed
	default:
	}
	select {
	case c.data <- out{b: build()}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.wdone:
		return ErrClosed
	case <-c.quit:
		return ErrClosed
	}
}
