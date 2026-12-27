package link

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// statusErr is the error of a final status: nil for OK. After Close began, a
// session that ended is the link that closed.
func (l *link) statusErr(op string, s core.Status, detail []byte) error {
	switch {
	case s == core.StatusOK:
		return nil
	case l.closing && s == core.StatusUnavailable:
		return ErrClosed
	}
	return &StatusError{Code: s, Detail: detail, Op: op}
}

// causeErr is the error that a served call reports for the reason it ended.
func causeErr(cause error, op string) error {
	switch {
	case errors.Is(cause, context.Canceled):
		return &StatusError{Code: CodeCancelled, Op: op}
	case errors.Is(cause, context.DeadlineExceeded):
		return &StatusError{Code: CodeDeadlineExceeded, Op: op}
	}
	return cause
}

// ctxError is the error of a context that ended: its Err, except that a deadline
// is DEADLINE_EXCEEDED, which errors.Is also matches to context.DeadlineExceeded.
func ctxError(ctx context.Context, op string) error {
	if err := ctx.Err(); !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return &StatusError{Code: CodeDeadlineExceeded, Op: op}
}

func msToDuration(ms int) time.Duration { return time.Duration(ms) * time.Millisecond }

// rxCodec is the codec that decodes what arrives in this session, or nil.
func (l *link) rxCodec() Codec { return l.codecs[uint8(l.c.Peer().RxCodec)] }

// encode turns a value into the payload of the session's sending codec. A nil
// value is an empty payload, whatever the codec.
func (l *link) encode(v any) (payload []byte, err error) {
	info := l.Info()
	k := l.codecs[uint8(info.TxCodec)]
	switch {
	case v == nil:
		return nil, nil
	case k == nil && info.State != StateOpen:
		return nil, ErrNotOpen
	case k == nil:
		return nil, ErrNoCodec
	}
	defer func() {
		if p := recover(); p != nil {
			payload, err = nil, fmt.Errorf("link: codec %d panicked encoding %T: %v", k.ID(), v, p)
		}
	}()
	return k.Marshal(v)
}

// payload wraps bytes that arrived with the codec of the session.
func (l *link) payload(b []byte) Payload {
	return Payload{data: b, codec: l.codecs[uint8(l.Info().RxCodec)]}
}

// callContext returns the context of a call and the time it ends: the deadline
// of ctx, else the Method's, else the Config's, held to the wire's 2097151 ms.
func (l *link) callContext(ctx context.Context, m Method) (context.Context, context.CancelFunc, time.Time) {
	if dl, ok := ctx.Deadline(); ok {
		c, cancel := context.WithCancel(ctx)
		return c, cancel, dl
	}
	d := min(orElse(m.Deadline, l.cfg.Deadline), MaxDeadline)
	dl := time.Now().Add(d)
	c, cancel := context.WithDeadline(ctx, dl)
	return c, cancel, dl
}

// await posts o and waits for its end. A caller whose ctx ends first leaves the
// queue, or has its call cancelled (spec.md 7.4); a closing link ends it with [ErrClosed].
func (l *link) await(ctx context.Context, o *op, what string) (result, error) {
	if ctx.Err() != nil {
		return result{}, ctxError(ctx, what)
	}
	if err := l.post(func() { l.submit(o) }); err != nil {
		return result{}, err
	}
	select {
	case r := <-o.done:
		return r, r.err
	case <-ctx.Done():
		select {
		case r := <-o.done:
			return r, r.err
		default:
		}
		_ = l.post(func() { l.abandon(o) })
		return result{}, ctxError(ctx, what)
	case <-l.stopped:
		select {
		case r := <-o.done:
			return r, r.err
		default:
		}
		return result{}, ErrClosed
	}
}
