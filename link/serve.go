package link

import (
	"context"
	"iter"
)

// Served is one streaming call as its handler sees it, untyped. ctx of the
// handler ends as for a [Handler].
type Served struct{}

// Request decodes the payload of the REQUEST (a server-stream call) into dest.
func (s *Served) Request(dest any) error { return ErrNotImplemented }

// Recv decodes the next ITEM into dest and consumes it; [io.EOF] after the END.
func (s *Served) Recv(ctx context.Context, dest any) error { return ErrNotImplemented }

// Send sends v as the next RITEM, waiting for credit.
func (s *Served) Send(ctx context.Context, v any) error { return ErrNotImplemented }

// StreamHandler serves one streaming method. Its response is the payload of the
// REPLY of a call with a request stream; for the other shapes it is nil, and the
// REPLY has status 0 and no payload. An error ends the call with its status.
type StreamHandler func(ctx context.Context, s *Served) (response any, err error)

// Receiver is the incoming stream of a served call, typed.
type Receiver[Q any] struct{}

// Recv returns the next item and consumes it; [io.EOF] after the END.
func (r *Receiver[Q]) Recv(ctx context.Context) (Q, error) {
	var zero Q
	return zero, ErrNotImplemented
}

// All ranges over the items until the END.
func (r *Receiver[Q]) All(ctx context.Context) iter.Seq2[Q, error] { return nil }

// Sender is the outgoing stream of a served call, typed.
type Sender[R any] struct{}

// Send sends the next RITEM, waiting for credit.
func (s *Sender[R]) Send(ctx context.Context, r R) error { return ErrNotImplemented }

// ServeServerStream serves a method with one request and a stream of replies.
// Returning nil ends the stream with status OK.
func ServeServerStream[Q, R any](l Link, m Method, h func(ctx context.Context, q Q, out *Sender[R]) error) (stop func(), err error) {
	return nil, ErrNotImplemented
}

// ServeClientStream serves a method with a stream of requests and one reply.
func ServeClientStream[Q, R any](l Link, m Method, h func(ctx context.Context, in *Receiver[Q]) (R, error)) (stop func(), err error) {
	return nil, ErrNotImplemented
}

// ServeBidiStream serves a method with a stream of requests and a stream of replies.
func ServeBidiStream[Q, R any](l Link, m Method, h func(ctx context.Context, in *Receiver[Q], out *Sender[R]) error) (stop func(), err error) {
	return nil, ErrNotImplemented
}
