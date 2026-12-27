package link

import (
	"context"
	"errors"
	"io"
	"iter"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// Served is one streaming call as its handler sees it, untyped. ctx of the
// handler ends as for a [Handler]: context.Cause says why (context.Canceled,
// context.DeadlineExceeded, [ErrUnavailable] or [ErrClosed]) and, when the peer
// refused an RITEM or GRANT after every resend (STREAM_FAILED), the [*StatusError]
// with the status RESOURCE_EXHAUSTED: the handler is cancelled and the REPLY
// carries that status.
type Served struct {
	l   *link
	sc  *servedCall
	req Request
}

// Request decodes the payload of the REQUEST (a server-stream call) into dest.
func (s *Served) Request(dest any) error {
	if err := s.req.Decode(dest); err != nil {
		return &StatusError{Code: CodeInvalidArgument, Op: "stream"}
	}
	return nil
}

// Recv decodes the next ITEM into dest and consumes it; [io.EOF] after the END.
// An item that does not decode is [CodeInvalidArgument]. A call that ended
// early returns its status: CANCELLED, DEADLINE_EXCEEDED or UNAVAILABLE.
func (s *Served) Recv(ctx context.Context, dest any) error {
	sc := s.sc
	select {
	case b := <-sc.items:
		return s.take(b, dest)
	default:
	}
	select {
	case b := <-sc.items:
		return s.take(b, dest)
	case <-sc.end:
		select {
		case b := <-sc.items:
			return s.take(b, dest)
		default:
		}
		if sc.endErr != nil {
			return sc.endErr
		}
		return io.EOF
	case <-ctx.Done():
		return ctxError(ctx, "stream")
	}
}

// take returns the credit of one item and decodes it.
func (s *Served) take(p Payload, dest any) error {
	id := s.sc.id
	_ = s.l.post(func() { _ = s.l.c.Consume(core.Callee, id, 1, s.l.now()) })
	if err := p.Decode(dest); err != nil {
		return &StatusError{Code: CodeInvalidArgument, Op: "stream"}
	}
	return nil
}

// Send sends v as the next RITEM, waiting for credit.
func (s *Served) Send(ctx context.Context, v any) error {
	payload, err := s.l.encode(v)
	if err != nil {
		return err
	}
	_, err = s.l.await(ctx, newOp(opRItem, s.sc.channel, s.sc.id, payload), "stream")
	if errors.Is(err, core.ErrNotFound) {
		return causeErr(context.Cause(s.sc.ctx), "stream")
	}
	return err
}

// StreamHandler serves one streaming method. Its response is the payload of the
// REPLY of a call with a request stream; for the other shapes it is nil, and the
// REPLY has status 0 and no payload. An error ends the call with its status.
type StreamHandler func(ctx context.Context, s *Served) (response any, err error)

// Receiver is the incoming stream of a served call, typed.
type Receiver[Q any] struct{ s *Served }

// Recv returns the next item and consumes it; [io.EOF] after the END.
func (r *Receiver[Q]) Recv(ctx context.Context) (Q, error) {
	var q Q
	err := r.s.Recv(ctx, &q)
	return q, err
}

// All ranges over the items until the END; the error, if any, is the last pair.
func (r *Receiver[Q]) All(ctx context.Context) iter.Seq2[Q, error] { return seq(ctx, r.Recv) }

// Sender is the outgoing stream of a served call, typed.
type Sender[R any] struct{ s *Served }

// Send sends the next RITEM, waiting for credit.
func (s *Sender[R]) Send(ctx context.Context, r R) error { return s.s.Send(ctx, r) }

// ServeServerStream serves a method with one request and a stream of replies.
// Returning nil ends the stream with status OK.
func ServeServerStream[Q, R any](l Link, m Method, h func(ctx context.Context, q Q, out *Sender[R]) error) (stop func(), err error) {
	return l.ServeStream(m, func(ctx context.Context, s *Served) (any, error) {
		var q Q
		if err := s.Request(&q); err != nil {
			return nil, err
		}
		return nil, h(ctx, q, &Sender[R]{s})
	})
}

// ServeClientStream serves a method with a stream of requests and one reply.
func ServeClientStream[Q, R any](l Link, m Method, h func(ctx context.Context, in *Receiver[Q]) (R, error)) (stop func(), err error) {
	return l.ServeStream(m, func(ctx context.Context, s *Served) (any, error) {
		r, err := h(ctx, &Receiver[Q]{s})
		if err != nil {
			return nil, err
		}
		return r, nil
	})
}

// ServeBidiStream serves a method with a stream of requests and a stream of replies.
func ServeBidiStream[Q, R any](l Link, m Method, h func(ctx context.Context, in *Receiver[Q], out *Sender[R]) error) (stop func(), err error) {
	return l.ServeStream(m, func(ctx context.Context, s *Served) (any, error) {
		return nil, h(ctx, &Receiver[Q]{s}, &Sender[R]{s})
	})
}

// seq is the iterator form of a Recv: items until io.EOF, then an error if the call failed.
func seq[T any](ctx context.Context, recv func(context.Context) (T, error)) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for {
			v, err := recv(ctx)
			if errors.Is(err, io.EOF) {
				return
			}
			if !yield(v, err) || err != nil {
				return
			}
		}
	}
}
