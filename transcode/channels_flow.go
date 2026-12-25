package transcode

// channels_flow.go is the flow control of a channel (protocol 6.5.4). The channels
// share one TCP connection, so the gateway cannot stop reading for a slow one:
// each side sends messages only while it has credit, and what the gateway has
// received and no handler has taken is bounded for the whole connection.

import (
	"context"
	"errors"
	"strconv"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

const (
	// clientCredit is what the client may send before the gateway grants more,
	// and creditStep is how many messages a handler takes for each grant.
	clientCredit = 16
	creditStep   = 8
)

// closeBrace ends a frame whose message was written in front of it.
var closeBrace = []byte("}")

// appendChannelHead appends the start of a frame of a channel, up to and
// including the comma that follows its number: {"channel":N,
func appendChannelHead(dst []byte, n uint32) []byte {
	dst = append(dst, `{"channel":`...)
	return append(strconv.AppendUint(dst, uint64(n), 10), ',')
}

// addCredit takes a grant of credit from the client: 1 to 2147483647, added to
// what is left and capped at 2147483647.
func (ch *channel) addCredit(value []byte) {
	if ch.s.decided() {
		return
	}
	n, ok := smallInt(value)
	if !ok || n < 1 {
		ch.s.fail(apierr.MalformedChannelFrame(ch.c.h.domain, ch.method.FullName))
		return
	}
	for {
		have := ch.outCredit.Load()
		if ch.outCredit.CompareAndSwap(have, min(have+n, maxCredit)) {
			break
		}
	}
	signal(ch.creditWake)
}

// send is [outbound.send]: it waits for credit, and then for the connection's
// send queue. Senders that wait there are served in the order they came, so
// channels that send much take turns, a message each, and a large message
// delays the rest because messages are never interleaved (RFC 6455 5.4).
func (ch *channel) send(ctx context.Context, encoded []byte) error {
	if err := ch.takeCredit(ctx); err != nil {
		return err
	}
	var buf [48]byte
	head := append(appendChannelHead(buf[:0], ch.n), `"message":`...)
	return ch.c.conn.SendParts(ctx, ws.OpText, head, encoded, closeBrace)
}

// takeCredit spends one credit, waiting for the client to grant one when none is
// left. Ending the channel, or the connection, ends the wait.
func (ch *channel) takeCredit(ctx context.Context) error {
	for {
		have := ch.outCredit.Load()
		if have > 0 {
			if ch.outCredit.CompareAndSwap(have, have-1) {
				return nil
			}
			continue
		}
		select {
		case <-ch.creditWake:
		case <-ctx.Done():
			return ctx.Err()
		case <-ch.c.ctx.Done():
			return ws.ErrClosed
		}
	}
}

// last is [outbound.last]: the one response of a client-streaming call, sent
// once the call is over. It waits for credit as any message does, but not
// longer than the call has: a cancel, the deadline or the end of the connection
// ends the wait, and the status then says so in place of OK, because a status
// of OK for a response that was not delivered would be false.
func (ch *channel) last(encoded []byte) (error, bool) {
	ctx, stop := ch.lastContext()
	defer stop()
	err := ch.send(ctx, encoded)
	ch.mu.Lock()
	cancelled := ch.cancelled
	ch.mu.Unlock()
	switch {
	case err == nil:
		return nil, false
	case ch.c.ctx.Err() != nil:
		return err, true
	case cancelled:
		return apierr.ChannelCancelled(ch.c.h.domain, ch.method.FullName), false
	case errors.Is(err, context.DeadlineExceeded):
		return apierr.DeadlineExpired(ch.c.h.domain, ch.method.FullName), false
	}
	return err, true
}

// lastContext is the context of the wait of [channel.last].
func (ch *channel) lastContext() (context.Context, context.CancelFunc) {
	ctx, stop := context.WithCancel(ch.c.ctx)
	if d := ch.s.cx.Deadline; d > 0 {
		ctx, stop = context.WithDeadline(ch.c.ctx, ch.s.call.started.Add(d))
	}
	ch.mu.Lock()
	ch.stopLast = stop
	if ch.cancelled {
		stop()
	}
	ch.mu.Unlock()
	return ctx, stop
}

// signal wakes the one goroutine that waits on c, without waiting itself. A
// wake that nobody takes stays, so a waiter that comes later does not sleep
// through it.
func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}
