package transcode

// websocket_socket.go is the socket of one call (protocol 6.4): the session's
// requests and responses over a connection that carries nothing else. The
// frames are read in websocket_frames.go and written in websocket_send.go.

import (
	"context"
	"errors"

	"github.com/the-protobuf-project/runtime-go/transcode/middleware"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// frames is what a socket may do with its connection: read and write messages,
// and learn that the reading side has ended.
type frames interface {
	Recv(ctx context.Context) (ws.Message, error)
	Send(ctx context.Context, op ws.Opcode, payload []byte) error
	Dead() <-chan struct{}
	Err() error
}

// socket is the session's side of a connection of its own.
type socket struct {
	s      *session
	io     frames
	binary bool

	// requests holds the messages read and not yet taken; endCh is closed when
	// "end" is read.
	requests chan []byte
	endCh    chan struct{}

	// ended is whether the client's "end" was read, for the pump alone.
	ended bool
}

// newSocket attaches a session to a connection.
func (h *Handler) newSocket(io frames, call *Call, cx *middleware.CallCx, up upgrade) *socket {
	s := h.newSession(cx.Ctx)
	s.bind(call, cx)
	cx.Ctx = s.ctx
	x := &socket{s: s, io: io, binary: up.binary, endCh: make(chan struct{}),
		requests: make(chan []byte, max(h.socketConfig().RecvBuffer, 1))}
	s.in, s.out = x, x
	return x
}

// run serves the call until it ends and returns how, for the connection to act
// on.
func (x *socket) run(invoke func() error) sessionEnd {
	s := x.s
	go x.watch()
	go x.pump()
	s.startDeadline()
	go s.drive(invoke)
	<-s.endedCh
	return s.conclude()
}

// watch ends the call when the connection's reading side does: a client
// disconnect, a protocol error, idleness.
func (x *socket) watch() {
	select {
	case <-x.io.Dead():
		x.disconnected(x.io.Err())
	case <-x.s.endedCh:
	}
}

// disconnected ends the call with no status. The Close it names is the one the
// connection has already queued for the reason, if it has.
func (x *socket) disconnected(err error) {
	code, reason := abortFor(err)
	x.s.h.options.Logger.Debug("websocket call ended without a status", "method", x.s.call.Method.FullName, "error", err)
	x.s.end(finish{abort: true, code: code, reason: reason})
}

// abortFor is the Close that answers how the reading side ended.
func abortFor(err error) (int, string) {
	var closeErr *ws.CloseError
	var protocolErr *ws.ProtocolError
	switch {
	case errors.As(err, &closeErr):
		if closeErr.Code != 0 {
			return closeErr.Code, ""
		}
		return ws.CloseNormal, ""
	case errors.As(err, &protocolErr):
		return protocolErr.Code, protocolErr.Reason
	}
	return ws.CloseGoingAway, "idle timeout"
}
