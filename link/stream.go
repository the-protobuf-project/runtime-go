package link

import (
	"context"
	"iter"
)

// ServerStream is a call with one request and a stream of replies.
type ServerStream[R any] struct{ s *Stream }

// Recv returns the next reply, [io.EOF] at the end of a call that succeeded.
func (s *ServerStream[R]) Recv(ctx context.Context) (R, error) { return recv[R](ctx, s.s) }

// All ranges over the replies; the error, if any, is the last pair.
func (s *ServerStream[R]) All(ctx context.Context) iter.Seq2[R, error] { return seq(ctx, s.Recv) }

// Close cancels the call and releases it.
func (s *ServerStream[R]) Close() error { return s.s.Close() }

// ClientStream is a call with a stream of requests and one reply.
type ClientStream[Q, R any] struct{ s *Stream }

// Send sends the next request item, waiting for credit.
func (s *ClientStream[Q, R]) Send(ctx context.Context, q Q) error { return s.s.Send(ctx, q) }

// CloseAndRecv sends the END and waits for the single reply.
func (s *ClientStream[Q, R]) CloseAndRecv(ctx context.Context) (R, error) {
	var r R
	if err := s.s.CloseSend(ctx); err != nil {
		return r, err
	}
	err := s.s.Result(ctx, &r)
	return r, err
}

// Close cancels the call and releases it.
func (s *ClientStream[Q, R]) Close() error { return s.s.Close() }

// BidiStream is a call with a stream of requests and a stream of replies.
type BidiStream[Q, R any] struct{ s *Stream }

// Send sends the next request item, waiting for credit.
func (s *BidiStream[Q, R]) Send(ctx context.Context, q Q) error { return s.s.Send(ctx, q) }

// CloseSend sends the END of the request stream.
func (s *BidiStream[Q, R]) CloseSend(ctx context.Context) error { return s.s.CloseSend(ctx) }

// Recv returns the next reply, [io.EOF] at the end of a call that succeeded.
func (s *BidiStream[Q, R]) Recv(ctx context.Context) (R, error) { return recv[R](ctx, s.s) }

// All ranges over the replies.
func (s *BidiStream[Q, R]) All(ctx context.Context) iter.Seq2[R, error] { return seq(ctx, s.Recv) }

// Close cancels the call and releases it.
func (s *BidiStream[Q, R]) Close() error { return s.s.Close() }

func recv[R any](ctx context.Context, s *Stream) (R, error) {
	var r R
	err := s.Recv(ctx, &r)
	return r, err
}

// CallServerStream sends q and returns the stream of replies.
func CallServerStream[Q, R any](ctx context.Context, l Link, m Method, q Q) (*ServerStream[R], error) {
	s, err := l.OpenStream(ctx, m, q)
	if err != nil {
		return nil, err
	}
	return &ServerStream[R]{s}, nil
}

// OpenClientStream starts a call whose request is a stream.
func OpenClientStream[Q, R any](ctx context.Context, l Link, m Method) (*ClientStream[Q, R], error) {
	s, err := l.OpenStream(ctx, m, nil)
	if err != nil {
		return nil, err
	}
	return &ClientStream[Q, R]{s}, nil
}

// OpenBidiStream starts a call whose request and reply are streams.
func OpenBidiStream[Q, R any](ctx context.Context, l Link, m Method) (*BidiStream[Q, R], error) {
	s, err := l.OpenStream(ctx, m, nil)
	if err != nil {
		return nil, err
	}
	return &BidiStream[Q, R]{s}, nil
}
