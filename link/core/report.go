package core

import "errors"

// held is a callback kept back while a session ends, so that the completions
// come after every table is cleared and before SESSION_LOST.
type held struct {
	isEvent bool
	event   Event
	result  Completion
}

// reporter runs the callbacks of the Listener and contains what they do wrong:
// a panic is kept and raised again when the entry point is done, so that the
// core is whole when the program sees it (the Kotlin core does the same).
type reporter struct {
	l       Listener
	depth   int
	thrown  any
	failed  bool
	holding bool
	queue   []held
}

// errHandlerPanic is the result of a handler that panicked.
var errHandlerPanic = errors.New("link/core: handler panicked")

func (r *reporter) inCallback() bool { return r.depth > 0 }

// settle ends a callback: it takes a panic and keeps the first one.
func (r *reporter) settle(err *error) {
	r.depth--
	if p := recover(); p != nil {
		if !r.failed {
			r.thrown, r.failed = p, true
		}
		if err != nil {
			*err = errHandlerPanic
		}
	}
}

// rethrow raises the first panic of a callback once no callback is running.
func (r *reporter) rethrow() {
	if r.failed && r.depth == 0 {
		p := r.thrown
		r.thrown, r.failed = nil, false
		panic(p)
	}
}

func (r *reporter) event(code EventCode, arg, arg2 int32) {
	e := Event{Code: code, Arg: arg, Arg2: arg2}
	if r.holding {
		r.queue = append(r.queue, held{isEvent: true, event: e})
		return
	}
	r.runEvent(e)
}

func (r *reporter) result(c Completion) {
	if r.holding {
		c.Payload = nil
		r.queue = append(r.queue, held{result: c})
		return
	}
	r.runResult(c)
}

func (r *reporter) runEvent(e Event) {
	r.depth++
	defer r.settle(nil)
	r.l.OnEvent(e)
}

func (r *reporter) runResult(c Completion) {
	r.depth++
	defer r.settle(nil)
	r.l.OnResult(c)
}

func (r *reporter) message(m Message) (err error) {
	r.depth++
	defer r.settle(&err)
	return r.l.OnMessage(m)
}

func (r *reporter) request(m Request) (err error) {
	r.depth++
	defer r.settle(&err)
	return r.l.OnRequest(m)
}

func (r *reporter) item(m Item) (err error) {
	r.depth++
	defer r.settle(&err)
	return r.l.OnItem(m)
}

// hold starts to keep callbacks back; release runs them in order.
func (r *reporter) hold() { r.holding = true; r.queue = r.queue[:0] }

func (r *reporter) release() {
	r.holding = false
	for i := 0; i < len(r.queue); i++ {
		h := r.queue[i]
		if h.isEvent {
			r.runEvent(h.event)
		} else {
			r.runResult(h.result)
		}
	}
	r.queue = r.queue[:0]
}

// handlerStatus maps the error of a handler to the ACK status and counts the
// results that Link cannot use (spec.md section 7.3).
func (c *Core) handlerStatus(err error) int {
	status, bad := ackOfResult(err)
	if bad {
		c.ctr[HandlerBadResult]++
	}
	return status
}

// ackOfResult maps the error of a handler to the ACK status, and says whether
// it is a result that Link cannot use (answered MALFORMED).
func ackOfResult(err error) (status int, bad bool) {
	switch {
	case err == nil:
		return ackOK, false
	case errors.Is(err, ErrBusy):
		return ackBusy, false
	case errors.Is(err, ErrNoHandler):
		return ackNoHandler, false
	case errors.Is(err, ErrUnknownID):
		return ackUnknownID, false
	case errors.Is(err, ErrUnsupported):
		return ackUnsupported, false
	case errors.Is(err, ErrInvalidArgument):
		return ackMalformed, false
	}
	return ackMalformed, true
}
