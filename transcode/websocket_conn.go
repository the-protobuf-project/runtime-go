package transcode

// websocket_conn.go is the connection: it takes the socket from net/http, runs
// the one session it carries, and turns the session's final status into the
// Close. Framing, ping, idle and write timeouts live in package ws; the session
// reaches the connection only through [frames] and never closes it.

import (
	"context"
	"errors"
	"net/http"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/middleware"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// sessionEnd is how a session ended, for the connection to act on.
type sessionEnd struct {
	// frame is the status frame to send, nil when none is (protocol 6.4.7: a
	// client disconnect and a protocol close send no status).
	frame []byte

	// code and reason are those of the Close that follows.
	code   int
	reason string

	// abort is true when what is queued is not worth sending first.
	abort bool

	// failure is the failure, for the completion phase; nil for OK.
	failure *apierr.Error
}

// runConnection upgrades the request and serves one session on it. opened says
// whether the 101 was sent; when it was not, err says why and nothing has been
// written.
func (h *Handler) runConnection(w http.ResponseWriter, call *Call, cx *middleware.CallCx, up upgrade, invoke func(*session) error) (end sessionEnd, opened bool, err error) {
	if h.sockets.closed() {
		return end, false, apierr.ShuttingDown(h.domain, call.Method.FullName).WithHTTP(http.StatusServiceUnavailable)
	}
	config := h.socketConfig()
	nc, br, err := ws.Upgrade(w, up.key, up.protocol, config.WriteTimeout)
	if err != nil {
		if errors.Is(err, ws.ErrNotHijackable) {
			return end, false, apierr.UpgradeUnavailable(h.domain, call.Method.FullName)
		}
		h.options.Logger.Debug("websocket handshake not written", "error", err)
		return end, true, nil
	}

	conn := ws.New(nc, br, config)
	x := h.newSocket(conn, call, cx, up)
	s := x.s
	entry := &socketEntry{s: s, conn: conn.Drop}
	if !h.sockets.add(entry) {
		s.fail(apierr.ShuttingDown(h.domain, call.Method.FullName))
	}
	defer h.sockets.remove(entry)

	end = x.run(func() error { return invoke(s) })
	if end.frame != nil {
		_ = conn.Send(context.Background(), ws.OpText, end.frame)
	}
	if end.abort {
		conn.Abort(end.code, end.reason)
	} else {
		conn.Close(end.code, end.reason)
	}
	return end, true, nil
}
