package link

import (
	"context"
	"iter"
)

// Stream is one open streaming call as the caller sees it, untyped (spec.md
// section 7.7). The typed views below are the usual way to use it. Credit is
// the back-pressure: Send waits while the peer has no room, and Recv grants
// room back to the peer only when it returns, so a reader that stops reading
// stops the writer.
type Stream struct{}

// Send encodes v and sends it as the next ITEM. It waits for credit and for a
// free slot, and returns [ErrUnsupported] when either stream window is 0 and
// [ErrInvalidArgument] after CloseSend.
func (s *Stream) Send(ctx context.Context, v any) error { return ErrNotImplemented }

// CloseSend sends the END of the request stream, once, behind the last ITEM.
func (s *Stream) CloseSend(ctx context.Context) error { return ErrNotImplemented }

// Recv decodes the next RITEM into dest and consumes it. It returns [io.EOF]
// when the call ended with status OK and a [*StatusError] for any other status.
func (s *Stream) Recv(ctx context.Context, dest any) error { return ErrNotImplemented }

// Result waits for the REPLY, decodes its payload into dest (nil to ignore it)
// and returns its status as an error. It is the single response of a call with a
// request stream.
func (s *Stream) Result(ctx context.Context, dest any) error { return ErrNotImplemented }

// Close cancels the call if it is open (a CANCEL is sent when needed) and
// releases it. It is safe to call twice and after the call ended.
func (s *Stream) Close() error { return ErrNotImplemented }

// ServerStream is a call with one request and a stream of replies.
type ServerStream[R any] struct{}

// Recv returns the next reply, [io.EOF] at the end of a call that succeeded.
func (s *ServerStream[R]) Recv(ctx context.Context) (R, error) {
	var zero R
	return zero, ErrNotImplemented
}

// All ranges over the replies; the error, if any, is the last pair.
func (s *ServerStream[R]) All(ctx context.Context) iter.Seq2[R, error] { return nil }

// Close cancels the call and releases it.
func (s *ServerStream[R]) Close() error { return ErrNotImplemented }

// ClientStream is a call with a stream of requests and one reply.
type ClientStream[Q, R any] struct{}

// Send sends the next request item, waiting for credit.
func (s *ClientStream[Q, R]) Send(ctx context.Context, q Q) error { return ErrNotImplemented }

// CloseAndRecv sends the END and waits for the single reply.
func (s *ClientStream[Q, R]) CloseAndRecv(ctx context.Context) (R, error) {
	var zero R
	return zero, ErrNotImplemented
}

// Close cancels the call and releases it.
func (s *ClientStream[Q, R]) Close() error { return ErrNotImplemented }

// BidiStream is a call with a stream of requests and a stream of replies.
type BidiStream[Q, R any] struct{}

// Send sends the next request item, waiting for credit.
func (s *BidiStream[Q, R]) Send(ctx context.Context, q Q) error { return ErrNotImplemented }

// CloseSend sends the END of the request stream.
func (s *BidiStream[Q, R]) CloseSend(ctx context.Context) error { return ErrNotImplemented }

// Recv returns the next reply, [io.EOF] at the end of a call that succeeded.
func (s *BidiStream[Q, R]) Recv(ctx context.Context) (R, error) {
	var zero R
	return zero, ErrNotImplemented
}

// All ranges over the replies.
func (s *BidiStream[Q, R]) All(ctx context.Context) iter.Seq2[R, error] { return nil }

// Close cancels the call and releases it.
func (s *BidiStream[Q, R]) Close() error { return ErrNotImplemented }

// CallServerStream sends q and returns the stream of replies.
func CallServerStream[Q, R any](ctx context.Context, l Link, m Method, q Q) (*ServerStream[R], error) {
	return nil, ErrNotImplemented
}

// OpenClientStream starts a call whose request is a stream.
func OpenClientStream[Q, R any](ctx context.Context, l Link, m Method) (*ClientStream[Q, R], error) {
	return nil, ErrNotImplemented
}

// OpenBidiStream starts a call whose request and reply are streams.
func OpenBidiStream[Q, R any](ctx context.Context, l Link, m Method) (*BidiStream[Q, R], error) {
	return nil, ErrNotImplemented
}
