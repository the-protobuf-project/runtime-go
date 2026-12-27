package link

import (
	"context"
	"time"
)

// Request is a call that arrived at a served method.
type Request struct {
	Channel, ID, CallID int
	Deadline            time.Duration // what is left of the deadline of the REQUEST
	Payload
}

// Handler serves one unary method. ctx ends when the caller cancels (CALL_CANCELLED),
// when the deadline passes (CALL_EXPIRED) or when the session is lost, so a
// handler that honours it stops its work. The returned value is encoded as the
// REPLY; an error becomes its status ([*StatusError] keeps its code and detail,
// any other error is INTERNAL with no detail).
type Handler func(ctx context.Context, req Request) (response any, err error)

// Publish encodes v and publishes it on t. See [Link.Publish].
func Publish[T any](ctx context.Context, l Link, t Topic, v T) error {
	return ErrNotImplemented
}

// Subscribe returns a channel of the decoded publishes of t, closed when ctx
// ends. A message that fails to decode as T is skipped, not delivered as a zero
// value, and answered BUSY or MALFORMED as spec.md 7.3 says; use the untyped
// [Link.Subscribe] to see those.
func Subscribe[T any](ctx context.Context, l Link, t Topic) (<-chan T, error) {
	return nil, ErrNotImplemented
}

// Call sends q and returns the decoded reply. A reply that cannot be decoded is
// an error that is not a [*StatusError]: the call is complete and no CANCEL is sent.
func Call[Q, R any](ctx context.Context, l Link, m Method, q Q) (R, error) {
	var zero R
	return zero, ErrNotImplemented
}

// Serve installs h as the handler of m. A request that cannot be decoded as Q is
// acknowledged and answered with status INVALID_ARGUMENT; h does not run.
func Serve[Q, R any](l Link, m Method, h func(ctx context.Context, q Q) (R, error)) (stop func(), err error) {
	return nil, ErrNotImplemented
}
