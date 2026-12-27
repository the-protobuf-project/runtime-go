package link

import (
	"context"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// The callbacks of the core run inside one of its entry points, on the owner.
// They never call the core and never wait: a message goes to the bounded queue of
// each subscription, a request starts a handler goroutine, a completion ends the
// op of its caller, an event is recorded for settle. A payload is valid until the
// callback returns, so each is copied once, here.

// OnMessage hands a publish to the subscriptions of its topic.
func (l *link) OnMessage(m core.Message) error {
	msg := Message{Channel: m.Channel, ID: m.ID, Acknowledged: m.Acknowledged,
		Payload: Payload{data: append([]byte(nil), m.Payload...), codec: l.rxCodec()}}
	return l.reg.deliver(msg)
}

// OnRequest starts the handler of a call in its own goroutine.
func (l *link) OnRequest(r core.Request) error {
	h := l.reg.handler(r.Channel, r.ID)
	if h == nil {
		return core.ErrNoHandler
	}
	ctx, cancel := context.WithCancelCause(l.ctx)
	sc := &servedCall{id: r.CallID, channel: r.Channel, ctx: ctx, cancel: cancel}
	if h.stream != nil {
		sc.items, sc.end = make(chan Payload, l.window), make(chan struct{})
	}
	l.served[r.CallID] = sc
	req := Request{Channel: r.Channel, ID: r.ID, CallID: r.CallID,
		Deadline: msToDuration(r.DeadlineMs),
		Payload:  Payload{data: append([]byte(nil), r.Payload...), codec: l.rxCodec()}}
	l.hwg.Add(1)
	go l.runHandler(h, sc, req)
	return nil
}

// OnItem queues an ITEM of a served call or an RITEM of a call of this side. The
// window of the core bounds the queue, so a full one is a peer that broke it.
func (l *link) OnItem(i core.Item) error {
	var q chan Payload
	if i.Reply {
		if st := l.streams[i.CallID]; st != nil {
			q = st.items
		}
	} else if sc := l.served[i.CallID]; sc != nil {
		q = sc.items
	}
	if q == nil {
		return core.ErrNoHandler
	}
	select {
	case q <- Payload{data: append([]byte(nil), i.Payload...), codec: l.rxCodec()}:
		return nil
	default:
		return core.ErrBusy
	}
}

// OnResult ends the call, acknowledged publish or ping that the core reports.
func (l *link) OnResult(c core.Completion) {
	if c.CallID == 0 {
		if o := l.acks[c.Channel]; o != nil && c.Channel != 0 {
			delete(l.acks, c.Channel)
			o.finish(nil, l.statusErr("publish", c.Status, nil))
		}
		return
	}
	o := l.calls[c.CallID]
	if o == nil {
		return
	}
	delete(l.calls, c.CallID)
	payload := append([]byte(nil), c.Payload...)
	o.codec = l.rxCodec()
	if o.st != nil {
		delete(l.streams, c.CallID)
		o.st.codec = o.codec
		o.st.complete(l.statusErr("stream", c.Status, payload), payload)
		return
	}
	if c.Status != core.StatusOK {
		o.finish(nil, l.statusErr("call", c.Status, payload))
		return
	}
	o.finish(payload, nil)
}

// OnEvent records an event for the owner and ends the served calls that it ends.
func (l *link) OnEvent(e core.Event) {
	switch e.Code {
	case core.EventCanSend:
		l.canSend = true
	case core.EventOpen:
		l.opened = true
		l.emit(Event{Kind: EventOpen, Count: int(e.Arg)})
	case core.EventLost:
		l.lost = true
		l.endAllServed(ErrUnavailable)
		l.emit(Event{Kind: EventSessionLost, Cause: core.LostCause(e.Arg)})
	case core.EventCallCancelled:
		l.endServed(int(e.Arg), context.Canceled)
	case core.EventCallExpired:
		l.endServed(int(e.Arg), context.DeadlineExceeded)
	case core.EventRequestEnd:
		if sc := l.served[int(e.Arg)]; sc != nil {
			sc.endRequest(nil)
		}
	case core.EventStreamFailed:
		if sc := l.served[int(e.Arg)]; sc != nil {
			l.streamFailed(sc, l.statusErr("stream", core.Status(e.Arg2), nil))
		}
	default:
		l.emitSetup(e)
	}
}
