package link

import (
	"context"
	"errors"
	"io"
	"sync/atomic"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// Stream is one open streaming call as the caller sees it, untyped (spec.md
// section 7.7). The typed views below are the usual way to use it. Credit is
// the back-pressure: Send waits while the peer has no room, and Recv grants
// room back to the peer only when it returns, so a reader that stops reading
// stops the writer. The context of the call covers the whole stream: its
// deadline is the deadline_ms of the REQUEST and its end cancels the call.
type Stream struct {
	l       *link
	channel int
	callID  int // set at acceptance, before OpenStream returns
	items   chan Payload
	done    chan struct{} // closed with the end of the call
	cancel  context.CancelFunc
	sealed  atomic.Bool // CloseSend was called

	dropped  bool   // the caller ended the call: items not yet taken are dropped; read after done is closed
	finished bool   // owner only
	err      error  // the final status; read after done is closed
	payload  []byte // the REPLY; read after done is closed
	codec    Codec  // the codec of the session that carried it
}

// OpenStream starts a streaming call (spec.md section 7.7); request is the
// payload of the REQUEST, nil when the caller streams requests. It returns
// when the core took the REQUEST: [ErrUnsupported] when either stream window is
// 0, [ErrNotOpen] before the session is OPEN. The context ends the call.
func (l *link) OpenStream(ctx context.Context, m Method, request any) (*Stream, error) {
	if err := l.usable(); err != nil {
		return nil, err
	}
	if l.window == 0 {
		return nil, ErrUnsupported
	}
	payload, err := l.encode(request)
	if err != nil {
		return nil, err
	}
	cctx, cancel, until := l.callContext(ctx, m)
	st := &Stream{l: l, channel: m.Channel, items: make(chan Payload, l.window),
		done: make(chan struct{}), cancel: cancel}
	o := newOp(opCall, m.Channel, m.ID, payload)
	o.until, o.st = until, st
	if _, err := l.await(cctx, o, "stream"); err != nil {
		cancel()
		return nil, err
	}
	context.AfterFunc(cctx, func() { _ = l.post(func() { l.cancelStream(st, ctxError(cctx, "stream")) }) })
	return st, nil
}

// complete is the end of the call, on the owner; err is nil for status OK.
func (s *Stream) complete(err error, payload []byte) {
	if s.finished {
		return
	}
	s.finished, s.err, s.payload = true, err, payload
	close(s.done)
	s.cancel()
}

// cancelStream ends a call of this side: the core cancels it, once, and the caller gets err.
func (l *link) cancelStream(s *Stream, err error) {
	if s.finished {
		return
	}
	if l.streams[s.callID] == s {
		delete(l.streams, s.callID)
		delete(l.calls, s.callID)
		_ = l.c.Cancel(s.callID, l.now())
	}
	s.dropped = true
	s.complete(err, nil)
}

// final is what Recv returns when the call is over and the items are taken.
func (s *Stream) final() error {
	if s.err != nil {
		return s.err
	}
	return io.EOF
}

// Send encodes v and sends it as the next ITEM. It waits for credit and for a
// free slot, and returns [ErrUnsupported] when either stream window is 0 and
// [ErrInvalidArgument] after CloseSend. A call that ended returns its status.
func (s *Stream) Send(ctx context.Context, v any) error {
	if s.sealed.Load() {
		return ErrInvalidArgument
	}
	payload, err := s.l.encode(v)
	if err != nil {
		return err
	}
	return s.sent(s.send(ctx, newOp(opItem, s.channel, s.callID, payload)))
}

// CloseSend sends the END of the request stream, once, behind the last ITEM.
func (s *Stream) CloseSend(ctx context.Context) error {
	if !s.sealed.CompareAndSwap(false, true) {
		return ErrInvalidArgument
	}
	err := s.send(ctx, newOp(opEnd, s.channel, s.callID, nil))
	if errors.Is(err, core.ErrNotFound) {
		select {
		case <-s.done:
			return s.err // the peer answered before the END: nothing is left to end, and Result has the reply
		default:
		}
	}
	return s.sent(err)
}

func (s *Stream) send(ctx context.Context, o *op) error {
	_, err := s.l.await(ctx, o, "stream")
	return err
}

// sent maps the refusal of a call that is over to the way it ended.
func (s *Stream) sent(err error) error {
	if !errors.Is(err, core.ErrNotFound) {
		return err
	}
	select {
	case <-s.done:
		if s.err != nil {
			return s.err
		}
	default:
	}
	return err
}

// Recv decodes the next RITEM into dest and consumes it. It returns [io.EOF]
// when the call ended with status OK and a [*StatusError] for any other status,
// after the items that arrived before it. A call that the caller ended (its
// context, or Close) returns its error at once and drops the items not yet taken.
func (s *Stream) Recv(ctx context.Context, dest any) error {
	select {
	case <-s.done:
		if s.dropped {
			return s.err
		}
	default:
	}
	select {
	case b := <-s.items:
		return s.take(b, dest)
	default:
	}
	select {
	case b := <-s.items:
		return s.take(b, dest)
	case <-s.done:
		if s.dropped {
			return s.err
		}
		select {
		case b := <-s.items:
			return s.take(b, dest)
		default:
		}
		return s.final()
	case <-ctx.Done():
		return ctxError(ctx, "stream")
	}
}

func (s *Stream) take(p Payload, dest any) error {
	_ = s.l.post(func() { _ = s.l.c.Consume(core.Caller, s.callID, 1, s.l.now()) })
	return p.Decode(dest)
}

// Result waits for the REPLY, decodes its payload into dest (nil to ignore it)
// and returns its status as an error. It is the single response of a call with a
// request stream.
func (s *Stream) Result(ctx context.Context, dest any) error {
	select {
	case <-s.done:
	case <-ctx.Done():
		return ctxError(ctx, "stream")
	}
	if s.err != nil || dest == nil {
		return s.err
	}
	return Payload{data: s.payload, codec: s.codec}.Decode(dest)
}

// Close cancels the call if it is open (a CANCEL is sent when needed) and
// releases it. It is safe to call twice and after the call ended.
func (s *Stream) Close() error {
	ack := make(chan struct{})
	err := &StatusError{Code: CodeCancelled, Op: "stream"}
	if s.l.post(func() { s.l.cancelStream(s, err); close(ack) }) == nil {
		<-ack
	}
	return nil
}
