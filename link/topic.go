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

// Handler serves one unary method. ctx ends when the caller cancels (cause
// context.Canceled), when the deadline passes (cause context.DeadlineExceeded),
// when the session is lost (cause [ErrUnavailable]) and when the link closes
// (cause [ErrClosed]); context.Cause says which, ctx.Err() is context.Canceled
// in each. A handler that follows it stops its work. The returned value is
// encoded as the REPLY; an error becomes its status: [*StatusError] keeps its
// code and detail, any other error is INTERNAL with no detail, and a
// [*StatusError] with code OK is INTERNAL too (failing with OK is refused).
type Handler func(ctx context.Context, req Request) (response any, err error)

// typedLink is what the typed functions use of the implementation to decode on
// the owner, which a foreign [Link] does not offer.
type typedLink interface {
	subscribeWith(ctx context.Context, t Topic, offer func(Message) offerResult, room func() bool, end func()) error
	bufferSize() int
}

// Publish encodes v and publishes it on t. See [Link.Publish].
func Publish[T any](ctx context.Context, l Link, t Topic, v T) error {
	return l.Publish(ctx, t, v)
}

// Subscribe returns a channel of the decoded publishes of t, closed when ctx
// ends. A message that fails to decode as T is skipped, not delivered as a zero
// value, and answered MALFORMED when no other subscriber of the topic took it
// (spec.md 7.3); use the untyped [Link.Subscribe] to see those. A full channel
// answers BUSY: the publisher sends an acknowledged message again. Several
// subscribers of one topic each get every message; see [Link.Subscribe].
func Subscribe[T any](ctx context.Context, l Link, t Topic) (<-chan T, error) {
	tl, ok := l.(typedLink)
	if !ok {
		return bridge[T](ctx, l, t)
	}
	ch := make(chan T, tl.bufferSize())
	offer := func(m Message) offerResult {
		var v T
		if m.Decode(&v) != nil {
			return offerBad
		}
		select {
		case ch <- v:
			return offerTaken
		default:
			return offerFull
		}
	}
	room := func() bool { return len(ch) < cap(ch) }
	if err := tl.subscribeWith(ctx, t, offer, room, func() { close(ch) }); err != nil {
		return nil, err
	}
	return ch, nil
}

// bridge decodes the messages of a Link of another implementation in a goroutine
// that ends with ctx or the link.
func bridge[T any](ctx context.Context, l Link, t Topic) (<-chan T, error) {
	in, err := l.Subscribe(ctx, t)
	if err != nil {
		return nil, err
	}
	out := make(chan T)
	go func() {
		defer close(out)
		for m := range in {
			var v T
			if m.Decode(&v) != nil {
				continue
			}
			select {
			case out <- v:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// Call sends q and returns the decoded reply. A reply that cannot be decoded is
// an error that is not a [*StatusError]: the call is complete and no CANCEL is sent.
func Call[Q, R any](ctx context.Context, l Link, m Method, q Q) (R, error) {
	var r R
	err := l.Call(ctx, m, q, &r)
	return r, err
}

// Serve installs h as the handler of m. A request that cannot be decoded as Q is
// answered with status INVALID_ARGUMENT; h does not run.
func Serve[Q, R any](l Link, m Method, h func(ctx context.Context, q Q) (R, error)) (stop func(), err error) {
	return l.Serve(m, func(ctx context.Context, req Request) (any, error) {
		var q Q
		if err := req.Decode(&q); err != nil {
			return nil, &StatusError{Code: CodeInvalidArgument, Op: "serve"}
		}
		r, err := h(ctx, q)
		if err != nil {
			return nil, err
		}
		return r, nil
	})
}
