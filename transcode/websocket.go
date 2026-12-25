package transcode

// websocket.go is the upgrade pipeline: everything of protocol 6.4.3 that comes
// before the 101, in its order. The first failure is the one reported.

import (
	"net/http"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/middleware"
	"github.com/the-protobuf-project/runtime-go/transcode/route"
)

// serveUpgrade serves a request that asks for a WebSocket.
//
// The three parts are kept apart: the checks here, which end in an HTTP
// response; [session], the state of one call; and the connection, which runs
// one session and turns its final status into the Close (websocket_conn.go).
func (h *Handler) serveUpgrade(w http.ResponseWriter, r *http.Request, path string) {
	// 1. Routing: by path, over streaming methods, the HTTP method ignored.
	resolved, chosen, err := h.routeStreaming(r.Method, path)
	if err != nil {
		if chosen != nil {
			_ = h.reportFailure(w, err, resolved.Route.Handler)
		} else {
			h.renderError(w, err)
		}
		return
	}
	method, handler := *chosen, resolved.Route.Handler

	// 2 to 4. The handshake, the Origin, the subprotocol.
	key, err := h.checkHandshake(r, method.FullName)
	if err == nil {
		err = h.checkOrigin(r, method.FullName)
	}
	var up upgrade
	if err == nil {
		up, err = h.chooseProtocol(r, method.FullName)
	}
	if err != nil {
		_ = h.reportFailure(w, err, handler)
		return
	}
	up.key = key

	// 5. URL binding.
	call, err := h.newSocketCall(r, &resolved, method, up)
	if err == nil {
		if binder, ok := h.dispatch.(UpgradeBinder); ok {
			err = binder.BindUpgrade(call)
		}
	}
	if err != nil {
		_ = h.reportFailure(w, err, handler)
		return
	}

	h.serveSocketCall(w, call, up)
}

// admission is a call on its way into the handler: the middleware selected for
// it, its context, and the dispatcher call that serves it.
type admission struct {
	selected middleware.Selected
	cx       *middleware.CallCx
	invoke   func(*session) error
}

// newAdmission starts the admission of a bound call. The completion phase runs
// against it once, whatever happens.
func (h *Handler) newAdmission(call *Call) *admission {
	return &admission{selected: h.interceptors(call.Handler), cx: newCallCx(call.cx, call.started)}
}

// admit runs steps 6 and 7: the middleware, once, and the dispatcher. It is the
// same for a socket of its own and for a channel, so that a method behaves the
// same on both (protocol 6.5.3).
func (h *Handler) admit(call *Call, a *admission) error {
	// 6. Middleware, once, before the 101. The deadline is read after the route
	// phase, so one a hook set or capped is the one the call gets.
	if err := h.runRoute(call.cx, a.selected); err != nil {
		return err
	}
	a.cx.Deadline, _ = middleware.ParseGrpcTimeout(a.cx.Metadata.Text("grpc-timeout"))
	if err := runRequest(a.cx, a.selected); err != nil {
		return err
	}

	// 7. The dispatcher.
	invoke, err := h.socketInvoker(call)
	a.invoke = invoke
	return err
}

// routeStreaming is step 1 of protocol 6.4.3, for an upgrade request and for the
// open of a channel alike: the path is matched against the streaming methods
// with the HTTP method ignored, and otherwise as an ordinary GET. The method is
// nil when the failure arose before one was chosen, so that no override applies
// to it. httpMethod is only what a 405 names.
func (h *Handler) routeStreaming(httpMethod, path string) (route.Resolution, *route.Method, error) {
	resolved := h.table.ResolveStreaming(path)
	if resolved.Outcome != route.Matched {
		resolved = h.table.Resolve(http.MethodGet, path)
		switch resolved.Outcome {
		case route.NotFound:
			return resolved, nil, apierr.RouteNotFound(path, h.domain)
		case route.MethodNotAllowed:
			return resolved, nil, apierr.MethodNotAllowed(httpMethod, resolved.Allow, h.domain)
		}
	}
	method, ok := h.table.Method(resolved.Route.Handler)
	if !ok {
		return resolved, nil, apierr.BindingMismatch(resolved.Route.Template, h.domain, "")
	}
	if !method.ServerStream && !method.ClientStream {
		return resolved, &method, apierr.WebSocketNotSupported(h.domain, method.FullName)
	}
	return resolved, &method, nil
}

// serveSocketCall runs steps 6 and 7 and opens the connection.
//
// The completion phase runs once, with the call's final outcome, whatever
// happened: a refusal before the 101 or the status of a call that was open.
func (h *Handler) serveSocketCall(w http.ResponseWriter, call *Call, up upgrade) {
	a := h.newAdmission(call)
	outcome := middleware.Outcome{Status: http.StatusSwitchingProtocols}
	defer func() { h.runComplete(a.cx, a.selected, outcome) }()
	refuse := func(err error) {
		failure := h.reportFailure(w, err, call.Handler)
		outcome = middleware.Outcome{Status: failure.HTTP, Err: failure}
	}

	if err := h.admit(call, a); err != nil {
		refuse(err)
		return
	}
	end, opened, err := h.runConnection(w, call, a.cx, up, a.invoke)
	switch {
	case err != nil:
		refuse(err)
	case opened && end.failure != nil:
		outcome = middleware.Outcome{Status: end.failure.HTTP, Err: end.failure}
	}
}

// socketInvoker is the dispatcher call for the method, or UNIMPLEMENTED when
// the dispatcher cannot serve it.
func (h *Handler) socketInvoker(call *Call) (func(*session) error, error) {
	if call.Method.ClientStream {
		if dispatcher, ok := h.dispatch.(DuplexDispatcher); ok {
			return func(s *session) error { return dispatcher.DispatchDuplex(call, &Duplex{s: s}) }, nil
		}
		return nil, call.Errorf(apierr.Unimplemented,
			"This method streams its requests, which this transcoder was not built to serve.")
	}
	if dispatcher, ok := h.dispatch.(StreamDispatcher); ok {
		return func(s *session) error { return dispatcher.DispatchStream(call, &Stream{sess: s}) }, nil
	}
	return nil, call.Errorf(apierr.Unimplemented,
		"This method streams its response, which this transcoder was not built to serve.")
}
