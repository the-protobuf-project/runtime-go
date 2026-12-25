package transcode

// websocket_session.go is one call over a WebSocket: URL binding done, the
// state machine that ends in exactly one status. It does not know whether it
// has a socket of its own (protocol 6.4) or is a channel of a shared one (6.5):
// the requests come from a [requests], the responses go to an [outbound], and
// it never closes the connection.

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/middleware"
	"github.com/the-protobuf-project/runtime-go/transcode/route"
)

// mode is the shape of the method being served.
type mode uint8

const (
	serverStream mode = iota
	clientStream
	bidirectional
)

// errCallEnded is what a handler's Send gets once the call has its status.
var errCallEnded = errors.New("transcode: the call has ended")

// finish is how a call was decided to end. The first one wins.
type finish struct {
	// err is the failure for a status frame, nil for OK.
	err error

	// panicked says err is the gateway's panic error, which no status override
	// moves (it is a 500 over HTTP too).
	panicked bool

	// abort ends the call with no status, with this Close.
	abort  bool
	code   int
	reason string
}

// requests is where a call's request messages come from.
type requests interface {
	// take returns the next message, io.EOF once the client has ended its side
	// and every message before it was taken, and the failure the call ended with
	// if it ended first.
	take() ([]byte, error)
}

// outbound is where a call's response messages go.
type outbound interface {
	// send writes one response message and waits as the transport's flow
	// control says. It gives up when ctx ends.
	send(ctx context.Context, encoded []byte) error

	// last writes the one response of a client-streaming call, once the call is
	// over. A non-nil err says the message could not be delivered, and abort
	// whether the call then ends with no status at all: otherwise err is the
	// failure the status reports in place of OK.
	last(encoded []byte) (err error, abort bool)
}

// session is one call: its method, its codec, its request source, its response
// sink and its single ending.
type session struct {
	h    *Handler
	call *Call
	cx   *middleware.CallCx
	mode mode
	in   requests
	out  outbound

	// routed is the method of a call that was routed before it was bound, so
	// that a call that ends in between has its method's status.
	routed *route.Method

	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	fin      *finish
	endedCh  chan struct{}
	trailers map[string]string
	timer    *time.Timer

	// onEnd, when set before the call can end, runs on the goroutine that
	// decided the ending, once. A channel uses it to send its status as soon as
	// the call is decided, whoever decided it.
	onEnd func()

	sendMu     sync.Mutex
	sealed     bool
	pending    []byte
	hasPending bool
}

// newSession builds the session of a call that is not ready yet. Its context
// ends with the call, however the call ends; [session.bind] attaches the call
// and [session.adopt] the context the middleware left.
//
// Detached from the parent's own cancellation: once the connection is hijacked,
// net/http still cancels the request's context on any read error of the socket,
// an idle timeout included, which would end the call as a failure of the
// handler instead of a disconnect. The connection reports its own end.
func (h *Handler) newSession(parent context.Context) *session {
	s := &session{h: h, endedCh: make(chan struct{})}
	s.ctx, s.cancel = context.WithCancel(context.WithoutCancel(parent))
	return s
}

// bind attaches the call, as soon as there is one, so that a call that ends
// before it starts still has its method for the status.
func (s *session) bind(call *Call, cx *middleware.CallCx) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.call, s.cx = call, cx
	switch {
	case call.Method.ClientStream && call.Method.ServerStream:
		s.mode = bidirectional
	case call.Method.ClientStream:
		s.mode = clientStream
	}
}

// adopt makes the context the handler and the hooks see the call's own, with
// the values the middleware put in it: it ends with the call, also when the
// call ended before the middleware was done.
func (s *session) adopt() {
	ctx, cancel := context.WithCancel(context.WithoutCancel(s.cx.Ctx))
	s.mu.Lock()
	before := s.cancel
	s.ctx, s.cancel = ctx, func() { before(); cancel() }
	ended := s.fin != nil
	s.mu.Unlock()
	if ended {
		cancel()
	}
	s.cx.Ctx = ctx
}

// hasBody is whether the matched rule declares a body.
func (s *session) hasBody() bool { return s.call.Route != nil && s.call.Route.Body }

// end records how the call ends. Only the first ending counts.
func (s *session) end(f finish) {
	s.mu.Lock()
	if s.fin != nil {
		s.mu.Unlock()
		return
	}
	s.fin = &f
	close(s.endedCh)
	s.cancel()
	hook := s.onEnd
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
}

// decided reports whether the call has its ending.
func (s *session) decided() bool {
	select {
	case <-s.endedCh:
		return true
	default:
		return false
	}
}

// fail ends the call with a failure, sent as a status frame.
func (s *session) fail(err error) { s.end(finish{err: err}) }

// startDeadline arms the deadline of section 7, which covers the whole call
// from the upgrade request, or from the open of a channel. None is armed when
// the call has none: this runtime adds no default of its own.
func (s *session) startDeadline() {
	if s.cx.Deadline <= 0 {
		return
	}
	remaining := max(s.cx.Deadline-time.Since(s.call.started), 0)
	s.mu.Lock()
	s.timer = time.AfterFunc(remaining, func() {
		s.fail(apierr.DeadlineExpired(s.h.domain, s.call.Method.FullName))
	})
	s.mu.Unlock()
}
