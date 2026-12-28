package link

import (
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// WithTrace sets the hook of the call tracing and the groups of events it gets
// (docs/tracing-hooks.md, section 3). A nil hook or a mask of 0 is the default:
// no event is made and every site of the engine costs one nil check. The hook
// runs on the owner goroutine of the link, inside the entry point that caused
// the event; it must not block and must not call the link. Each event is
// stamped with [trace.Now] in AtNs before the hook sees it. A panic of the hook
// is contained: the link goes on and says so with [EventTraceFault].
func WithTrace(t trace.Tracer, m trace.Mask) Option {
	return func(c *Config) { c.Trace, c.TraceMask = t, m }
}

// stamper puts the clock of this layer in the events and contains the panics of
// the hook of the application.
type stamper struct {
	t trace.Tracer
	l *link
}

// Trace implements [trace.Tracer].
func (s *stamper) Trace(e trace.Event) {
	if e.AtNs == 0 {
		e.AtNs = trace.Now()
	}
	defer func() {
		if recover() != nil {
			s.l.emit(Event{Kind: EventTraceFault})
		}
	}()
	s.t.Trace(e)
}

// traced is true when a hook is set and its mask is not 0.
func (l *link) traced() bool { return l.cfg.Trace != nil && l.cfg.TraceMask != 0 }

// traceAt is the stamp of this moment when a hook is set, else 0.
func (l *link) traceAt() int64 {
	if l.traced() {
		return trace.Now()
	}
	return 0
}

// handlerEvent tells the hook, on the owner, that the handler of the served
// call sc begins or ends; at is the stamp of the moment (0: no hook).
func (l *link) handlerEvent(begin bool, sc *servedCall, id int, at int64) {
	if at != 0 {
		_ = l.c.TraceHandler(begin, sc.channel, id, sc.id, 0, at)
	}
}

// traceHandler is handlerEvent for a goroutine of a handler: the event is made
// by the owner, in its order, with the stamp of the moment it happened.
func (l *link) traceHandler(begin bool, sc *servedCall, id int, at int64) {
	if at != 0 {
		_ = l.post(func() { l.handlerEvent(begin, sc, id, at) })
	}
}

// tracedCore returns cc with the hook of the link in it.
func (l *link) tracedCore(cc core.Config) core.Config {
	if l.traced() {
		cc.Trace, cc.TraceMask, cc.TraceHandlersAbove = &stamper{t: l.cfg.Trace, l: l}, l.cfg.TraceMask, true
	}
	return cc
}
