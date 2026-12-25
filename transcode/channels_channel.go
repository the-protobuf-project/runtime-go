package transcode

// channels_channel.go is one channel: the call that a connection of channels
// carries for a client (protocol 6.5). The session is the one of a socket of its
// own; this file is how it starts and ends on a shared connection.

import (
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/middleware"
	"github.com/the-protobuf-project/runtime-go/transcode/route"
)

// channel is one call on a connection of channels. It is the session's source
// of requests and its sink of responses; the flow control that stands between
// them and the connection is in channels_flow.go.
type channel struct {
	c      *chanConn
	n      uint32
	s      *session
	method route.Method

	// allowed is how many request messages the method takes: 0 or 1 for a
	// server-streaming call, by its rule's body, and -1 for a stream.
	allowed int

	// mu guards the request side: what was received and not yet taken.
	mu       sync.Mutex
	queue    [][]byte
	head     int
	queued   int64
	gotEnd   bool
	halfSaid bool  // The client was told that its "end" was reached.
	dropped  bool  // The queue was given back: nothing more is taken in.
	inCredit int64 // How many more messages the client may send.
	taken    int   // Taken since the last grant.
	received int
	wake     chan struct{} // A message or "end" arrived.

	// outCredit is how many more messages the handler may send; creditWake
	// signals a grant to a sender that waits.
	outCredit  atomic.Int64
	creditWake chan struct{}

	// cancelled says the client sent "cancel", and stopLast ends the wait of the
	// last response of a client-streaming call. Both are guarded by mu.
	cancelled bool
	stopLast  func()

	// tellMu orders the frames that tell of the channel itself, a grant or a
	// state, and the status; toldAll is set once the status is due, because
	// nothing of the channel may follow it. It is not the lock of the session's
	// sends, which a send that waits for credit holds.
	tellMu  sync.Mutex
	toldAll bool

	// done is closed when the handler has returned; nil if it never started.
	done chan struct{}
}

// opening is what the goroutine of a channel needs from its open.
type opening struct {
	open     openFrame
	url      *url.URL
	resolved route.Resolution
}

// newChannel makes the channel for an open that was routed. credit is how many
// messages the handler may send to begin with.
func (c *chanConn) newChannel(n uint32, matched *route.Route, method route.Method, credit int64) *channel {
	s := c.h.newSession(c.ctx)
	s.routed = &method
	ch := &channel{
		c: c, n: n, s: s, method: method, allowed: -1, inCredit: clientCredit,
		wake: make(chan struct{}, 1), creditWake: make(chan struct{}, 1),
	}
	if !method.ClientStream {
		ch.allowed = 0
		if matched.Body {
			ch.allowed = 1
		}
	}
	ch.outCredit.Store(credit)
	s.in, s.out = ch, ch
	return ch
}

// run serves the channel from its open to the return of its handler. The status
// is sent as soon as the call is decided, which is not when the handler
// returns: a cancel, the deadline or a shutdown decide it first.
func (ch *channel) run(p *opening) {
	defer ch.c.runners.Done()
	defer ch.c.release(ch) // The slot is held until the handler has returned.
	a := ch.start(p)
	<-ch.s.endedCh
	ch.finish(a)
	if ch.done != nil {
		<-ch.done
	}
}

// start does what a socket does before its 101, in the same order (protocol
// 6.4.3 from step 5), and then starts the handler. A failure ends the call, so
// the status says it. The admission is nil when the failure came before the
// middleware's turn, which has no completion phase to run.
func (ch *channel) start(p *opening) *admission {
	h, s := ch.c.h, ch.s
	call, err := h.bindSocketCall(ch.c.channelRequest(s.ctx, &p.open, p.url), &p.resolved, ch.method, ch.c.up)
	if err == nil {
		if binder, ok := h.dispatch.(UpgradeBinder); ok {
			err = binder.BindUpgrade(call)
		}
	}
	if err != nil {
		s.fail(err)
		return nil
	}

	a := h.newAdmission(call)
	s.bind(call, a.cx)
	if s.decided() { // Cancelled, or shut down, before the middleware's turn.
		return a
	}
	if err := h.admit(call, a); err != nil {
		s.fail(err)
		return a
	}
	if s.decided() { // Cancelled, or out of time, while the middleware ran.
		return a
	}
	s.adopt()
	s.startDeadline()
	ch.tell(stateOpen) // Before the handler starts, so before anything it sends.
	ch.done = make(chan struct{})
	go func() {
		defer close(ch.done)
		s.drive(func() error { return a.invoke(s) })
	}()
	return a
}

// finish writes the status, and runs the completion phase with the outcome.
func (ch *channel) finish(a *admission) {
	defer ch.c.statuses.Done()
	ch.dropQueue()
	ch.tellMu.Lock()
	ch.toldAll = true
	ch.tellMu.Unlock()
	end := ch.s.conclude()
	if end.frame != nil {
		ch.c.writeStatus(ch.c.ctx, ch.n, end.frame)
	}
	if a == nil {
		return
	}
	outcome := middleware.Outcome{Status: http.StatusSwitchingProtocols}
	if end.failure != nil {
		outcome = middleware.Outcome{Status: end.failure.HTTP, Err: end.failure}
	}
	ch.c.h.runComplete(a.cx, a.selected, outcome)
}

// cancel is the client giving the call up: CANCELLED, unless another status was
// decided already. It also ends the wait of a response that has no credit.
func (ch *channel) cancel() {
	ch.s.fail(apierr.ChannelCancelled(ch.c.h.domain, ch.method.FullName))
	ch.mu.Lock()
	ch.cancelled = true
	if ch.stopLast != nil {
		ch.stopLast()
	}
	ch.mu.Unlock()
}
