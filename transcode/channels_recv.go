package transcode

// channels_recv.go is the receiving side of a channel: the messages the client
// sent, held until a handler takes them (protocol 6.5.4).

import (
	"io"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// deliver takes a message the client sent. It never waits: a message the
// channel cannot take ends the channel, and the reader goes on to the next
// frame. A message for a call that has ended is ignored.
func (ch *channel) deliver(body []byte) {
	if ch.s.decided() {
		return
	}
	domain, name := ch.c.h.domain, ch.method.FullName
	var failure error
	ch.mu.Lock()
	switch {
	case ch.dropped:
		ch.mu.Unlock()
		return
	case ch.gotEnd:
		failure = apierr.MessageAfterEnd(domain, name)
	case ch.inCredit <= 0:
		failure = apierr.CreditExceeded(domain, name)
	case ch.allowed >= 0 && ch.received >= ch.allowed:
		failure = apierr.UnexpectedMessage(ch.allowed == 1, domain, name)
	case !ch.c.reserve(int64(len(body))):
		failure = apierr.BufferFull(domain, name)
	default:
		ch.queue = append(ch.queue, body)
		ch.queued += int64(len(body))
		ch.inCredit--
		ch.received++
	}
	ch.mu.Unlock()
	if failure != nil {
		ch.s.fail(failure)
		return
	}
	signal(ch.wake)
}

// clientEnd takes the client's "end". A second one is a frame after end.
func (ch *channel) clientEnd() {
	if ch.s.decided() {
		return
	}
	ch.mu.Lock()
	again := ch.gotEnd
	ch.gotEnd = true
	ch.mu.Unlock()
	if again {
		ch.s.fail(apierr.MessageAfterEnd(ch.c.h.domain, ch.method.FullName))
		return
	}
	signal(ch.wake)
}

// take is [requests.take]: the next message, with a grant of credit to the
// client for every creditStep taken by a call that receives a stream.
func (ch *channel) take() ([]byte, error) {
	for {
		if ch.s.decided() {
			return nil, ch.s.endedError()
		}
		ch.mu.Lock()
		if ch.head < len(ch.queue) {
			body := ch.queue[ch.head]
			ch.queue[ch.head] = nil
			ch.head++
			if ch.head == len(ch.queue) {
				ch.queue, ch.head = ch.queue[:0], 0
			}
			ch.queued -= int64(len(body))
			ch.c.buffered.Add(-int64(len(body)))
			grant := ch.method.ClientStream && ch.noteTaken()
			ch.mu.Unlock()
			if grant {
				ch.tell(grantOfCredit)
			}
			return body, nil
		}
		eof := ch.gotEnd
		say := eof && !ch.halfSaid && ch.method.ClientStream
		ch.halfSaid = ch.halfSaid || say
		ch.mu.Unlock()
		if eof {
			if say {
				ch.tell(stateHalfClosed)
			}
			return nil, io.EOF
		}
		select {
		case <-ch.wake:
		case <-ch.s.endedCh:
		}
	}
}

// noteTaken counts a taken message and reports whether a grant is due. The
// credit counts as given before the frame is written, which can only make the
// check of the next message stricter after a client that has seen the frame.
func (ch *channel) noteTaken() bool {
	ch.taken++
	if ch.taken < creditStep {
		return false
	}
	ch.taken -= creditStep
	ch.inCredit += creditStep
	return true
}

// The frames that tell the client of the channel itself, after its number.
const (
	grantOfCredit   = `"credit":8}` //nolint:gosec // G101: flow-control credit, not a credential.
	stateOpen       = `"state":"open"}`
	stateHalfClosed = `"state":"half_closed"}`
)

// tell sends one of them, unless the call has ended: the status is the last
// frame of a channel. The end of the call ends a wait for the queue.
func (ch *channel) tell(what string) {
	ch.tellMu.Lock()
	defer ch.tellMu.Unlock()
	if ch.toldAll {
		return
	}
	var buf [56]byte
	_ = ch.c.conn.Send(ch.s.ctx, ws.OpText, append(appendChannelHead(buf[:0], ch.n), what...))
}

// dropQueue gives back what the channel holds of the connection's buffer. The
// channel has ended, or its handler has returned, so nothing will take it.
func (ch *channel) dropQueue() {
	ch.mu.Lock()
	ch.c.buffered.Add(-ch.queued)
	ch.queue, ch.head, ch.queued = nil, 0, 0
	ch.dropped = true
	ch.mu.Unlock()
}

// reserve counts the bytes of a message received, or reports that they would
// take the connection over its bound, and counts nothing.
func (c *chanConn) reserve(n int64) bool {
	if c.buffered.Add(n) > c.limit {
		c.buffered.Add(-n)
		return false
	}
	return true
}
