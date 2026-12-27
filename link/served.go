package link

import (
	"context"
	"errors"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// servedCall is a call that arrived and whose handler runs in its own goroutine.
type servedCall struct {
	id, channel int
	ctx         context.Context
	cancel      context.CancelCauseFunc
	reply       *op // the reply, while it waits in a lane

	// A streaming call also has the queue of its ITEMs, bounded by the window of
	// the core, and end, which closes when no more items come: the END, a failure,
	// or the end of the call. endErr is set before it closes.
	items  chan Payload
	end    chan struct{}
	endErr error
	ended  bool
}

// endRequest closes the request stream, with err when it did not end well.
func (sc *servedCall) endRequest(err error) {
	if sc.end == nil || sc.ended {
		return
	}
	sc.ended, sc.endErr = true, err
	close(sc.end)
}

// endServed ends the served call id for a reason that the handler sees as the
// cause of its context: context.Canceled, context.DeadlineExceeded, ErrUnavailable
// or ErrClosed. It sends no reply.
func (l *link) endServed(id int, cause error) {
	sc := l.served[id]
	if sc == nil {
		return
	}
	delete(l.served, id)
	sc.cancel(cause)
	sc.endRequest(causeErr(cause, "stream"))
	if sc.reply != nil {
		sc.reply.gone = true
		sc.reply.finish(nil, nil)
	}
}

// endAllServed ends every served call for one reason.
func (l *link) endAllServed(cause error) {
	for id := range l.served {
		l.endServed(id, cause)
	}
}

// errPanic is the error of a handler that panicked.
var errPanic = errors.New("link: handler panicked")

// runHandler runs the handler of one call and sends its reply. A panic is
// contained and answered INTERNAL, as any error that is not a [*StatusError].
func (l *link) runHandler(h *handler, sc *servedCall, req Request) {
	defer l.hwg.Done()
	defer l.gids.add()()
	defer sc.cancel(context.Canceled)
	var (
		resp any
		err  error
	)
	func() {
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("%w: %v", errPanic, p)
			}
		}()
		if h.unary != nil {
			resp, err = h.unary(sc.ctx, req)
		} else {
			resp, err = h.stream(sc.ctx, &Served{l: l, sc: sc, req: req})
		}
	}()
	if sc.ctx.Err() != nil {
		return // the call ended: the core has freed it and nobody waits for a reply
	}
	status, payload := l.replyOf(resp, err)
	o := newOp(opReply, sc.channel, sc.id, payload)
	o.status = status
	_ = l.post(func() {
		if l.served[sc.id] != sc {
			o.finish(nil, nil)
			return
		}
		sc.reply = o
		l.submit(o)
	})
}

// replyOf turns the result of a handler into the status and payload of the
// REPLY. Failing with OK is refused: it is INTERNAL, never OK.
func (l *link) replyOf(resp any, err error) (int, []byte) {
	var se *StatusError
	switch {
	case err == nil:
		payload, eerr := l.encode(resp)
		if eerr != nil {
			return int(core.StatusInternal), nil
		}
		return 0, payload
	case errors.As(err, &se):
		if se.Code == CodeOK || se.Code > core.StatusUnauthenticated {
			return int(core.StatusInternal), nil
		}
		return int(se.Code), se.Detail
	case errors.Is(err, context.Canceled):
		return int(core.StatusCancelled), nil
	case errors.Is(err, context.DeadlineExceeded):
		return int(core.StatusDeadlineExceeded), nil
	}
	return int(core.StatusInternal), nil
}

// Serve installs the handler of m. A second Serve of the same channel and id is
// [ErrInvalidArgument]. Stopping removes the handler for new calls; a call
// that runs goes on to its reply.
func (l *link) Serve(m Method, h Handler) (func(), error) {
	return l.serve(m, &handler{unary: h})
}

// ServeStream installs the handler of a streaming method.
func (l *link) ServeStream(m Method, h StreamHandler) (func(), error) {
	return l.serve(m, &handler{stream: h})
}

func (l *link) serve(m Method, h *handler) (func(), error) {
	if err := l.usable(); err != nil {
		return nil, err
	}
	if err := l.checkRoute(m.Channel, m.ID); err != nil {
		return nil, err
	}
	return l.reg.serve(m, h)
}
