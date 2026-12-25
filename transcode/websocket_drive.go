package transcode

// websocket_drive.go runs the handler of a session and reads its requests.

import (
	"errors"
	"io"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
)

// drive starts the handler: a server-streaming call after its one message, when
// the rule has a body, and a call that receives a stream at once.
func (s *session) drive(invoke func() error) {
	if s.mode == serverStream && s.hasBody() {
		body, err := s.nextRequest()
		if errors.Is(err, io.EOF) {
			s.fail(apierr.MissingMessage(s.h.domain, s.call.Method.FullName))
		}
		if err != nil {
			return
		}
		s.call.Body = body
	}
	err, panicked := s.protect(invoke)
	s.end(finish{err: err, panicked: panicked})
}

// nextRequest is the next request message, as [requests.take] gives it.
func (s *session) nextRequest() ([]byte, error) { return s.in.take() }

// endedError is the failure the call ended with, for a reader that woke because
// it ended.
func (s *session) endedError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fin != nil && s.fin.err != nil {
		return s.fin.err
	}
	return errCallEnded
}

// protect runs the handler and turns a panic into the gateway's INTERNAL, as
// over HTTP.
func (s *session) protect(invoke func() error) (err error, panicked bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			s.h.options.Logger.Error("handler panicked", "panic", recovered)
			err, panicked = apierr.Panicked(s.h.domain, ""), true
		}
	}()
	return invoke(), false
}
