package transcode

// transcode.go is the request pipeline: route, negotiate, dispatch, render.

import (
	"net/http"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/codec"
	"github.com/the-protobuf-project/runtime-go/transcode/middleware"
	"github.com/the-protobuf-project/runtime-go/transcode/route"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// Dispatcher serves a resolved unary call. Generated code implements it by
// switching on [Call.Handler].
type Dispatcher interface {
	// Dispatch serves one call, returning a rendered reply or a failure.
	//
	// The failure should be a [*apierr.Error]; anything else is rendered as an
	// INTERNAL, because an error the transcoder cannot classify is a bug rather
	// than a message to hand the caller.
	Dispatch(call *Call) (*Reply, error)
}

// StreamDispatcher serves a resolved server-streaming call.
//
// Optional: a handler whose dispatcher does not implement it rejects streaming
// methods with UNIMPLEMENTED rather than serving them wrongly.
type StreamDispatcher interface {
	// DispatchStream serves one streaming call, writing messages through the
	// stream and returning the failure that ended it, if any.
	DispatchStream(call *Call, out *Stream) error
}

// DuplexDispatcher serves a resolved call that receives a stream of messages:
// a client-streaming or a bidirectional method, served over WebSocket only
// (protocol 6.4).
//
// Optional: a dispatcher without it answers such a call with UNIMPLEMENTED,
// before the upgrade. A server-streaming method needs only [StreamDispatcher],
// over HTTP and over WebSocket alike.
type DuplexDispatcher interface {
	// DispatchDuplex serves one call. It reads request messages with
	// [Duplex.Recv], writes response messages with [Duplex.Send], and returns
	// the failure that ends the call, or nil for OK.
	DispatchDuplex(call *Call, conn *Duplex) error
}

// UpgradeBinder is optional on a dispatcher: it checks the URL-bound part of a
// streaming call before the 101, so that a failure keeps its real HTTP status
// (protocol 6.4.3 step 5). Without it nothing is checked until the call is open,
// and a bad query parameter arrives as a status frame.
type UpgradeBinder interface {
	// BindUpgrade checks the captures and query parameters of call, and, for a
	// server-streaming rule without a body, validates the whole request. The
	// error is rendered as the answer to the upgrade request.
	BindUpgrade(call *Call) error
}

// Handler serves a generated route table over HTTP.
//
// It is an [net/http.Handler] and nothing more: it owns no listener and no
// lifecycle, so it mounts into an existing mux and inherits whatever the
// deployment already does about TLS, timeouts and shutdown.
type Handler struct {
	// table is the compiled route table, already sorted most-specific-first.
	table *route.Table

	// codecs are the codecs this handler was generated with.
	codecs *codec.Registry

	// dispatch serves resolved calls.
	dispatch Dispatcher

	// domain is the API's error domain, stamped into every ErrorInfo.
	domain string

	// stack is the middleware the handler runs around a call.
	stack *middleware.Stack

	// selected caches the stack resolved against each method, by handler index.
	//
	// Resolved once, at construction: a selector is a predicate over the method
	// table, and the method table is fixed at generation time. Doing it per
	// request would re-answer a question whose answer cannot change.
	selected []middleware.Selected

	// headers maps names between HTTP and gRPC metadata.
	headers middleware.Headers

	// annotators add metadata to a call from the request.
	annotators []middleware.Annotator

	// options are the tunables a deployment sets.
	options Options

	// sockets are the open WebSocket calls, for [Handler.Shutdown].
	sockets socketSet
}

// New builds a handler.
func New(table *route.Table, codecs *codec.Registry, dispatch Dispatcher, domain string, opts ...Option) *Handler {
	handler := &Handler{
		table:    table,
		codecs:   codecs,
		dispatch: dispatch,
		domain:   domain,
		stack:    middleware.NewStack(),
		headers:  middleware.DefaultHeaders(),
		options:  defaultOptions(),
	}
	for _, opt := range opts {
		opt(handler)
	}
	handler.resolveStack()
	return handler
}

// resolveStack resolves the middleware stack against every method.
func (h *Handler) resolveStack() {
	methods := h.table.Methods()
	h.selected = make([]middleware.Selected, len(methods))
	for i, method := range methods {
		h.selected[i] = h.stack.For(method)
	}
}

// interceptors returns the stack resolved for a handler index.
//
// An index outside the method table cannot happen — newCall rejects it before
// this is reached — but returning an empty selection rather than indexing blind
// keeps a generator bug from becoming a panic on the request path.
func (h *Handler) interceptors(handler int) middleware.Selected {
	if handler < 0 || handler >= len(h.selected) {
		return middleware.Selected{}
	}
	return h.selected[handler]
}

// Table returns the route table, for a test asserting on resolution directly.
func (h *Handler) Table() *route.Table { return h.table }

// ServeHTTP implements [net/http.Handler].
//
// Every failure — routing, negotiation, binding, the RPC's own status — leaves
// through [Handler.renderError], so a 404 and a mid-call PERMISSION_DENIED
// produce the same envelope shape. That single funnel is the structural fix for
// grpc-gateway rendering its three error paths differently.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer h.recoverPanic(w)

	// EscapedPath rather than Path, which net/http has already decoded.
	// Routing on the decoded path would let a %2F invent a segment boundary,
	// which is the one thing protocol §1.2 step 1 exists to prevent: a two-segment
	// resource name holding a slash would arrive indistinguishable from a
	// genuine three-segment one.
	path := r.URL.EscapedPath()

	if h.isChannelPath(path) {
		h.serveChannelPath(w, r)
		return
	}
	if ws.IsUpgrade(r.Header) {
		h.serveUpgrade(w, r, path)
		return
	}

	resolved := h.table.Resolve(r.Method, path)
	if h.routeFailed(w, r, &resolved, path) {
		return
	}
	// A method that takes a stream of requests has no plain HTTP form
	// (protocol 6.4.2).
	if method, ok := h.table.Method(resolved.Route.Handler); ok && method.ClientStream {
		_ = h.reportFailure(w, apierr.UpgradeRequired(r.ProtoMajor >= 2, h.domain, method.FullName), resolved.Route.Handler)
		return
	}

	call, err := h.newCall(r, &resolved)
	if err != nil {
		// A method is chosen, so the gateway's binding and validation failures
		// follow its status table; one naming its own status keeps it.
		_ = h.reportFailure(w, err, resolved.Route.Handler)
		return
	}
	h.serve(w, call)
}

// routeFailed renders a routing failure (protocol 1.5), reporting whether there
// was one.
func (h *Handler) routeFailed(w http.ResponseWriter, r *http.Request, resolved *route.Resolution, path string) bool {
	switch resolved.Outcome {
	case route.NotFound:
		h.renderError(w, apierr.RouteNotFound(path, h.domain))
		return true
	case route.MethodNotAllowed:
		h.renderError(w, apierr.MethodNotAllowed(r.Method, resolved.Allow, h.domain))
		return true
	}
	return false
}

// serve runs the middleware phases around one resolved call.
//
// The completion phase runs whatever happened, which is why it is deferred:
// every path out of here — a rejection in the route phase, a failed dispatch, a
// truncated stream — is a completed call that logging and metrics must see.
func (h *Handler) serve(w http.ResponseWriter, call *Call) {
	selected := h.interceptors(call.Handler)
	cx := newCallCx(call.cx, call.started)

	var reply *Reply
	var failure *apierr.Error
	defer func() { h.runComplete(cx, selected, outcomeOf(reply, failure)) }()

	if err := h.runRoute(call.cx, selected); err != nil {
		failure = h.reportFailure(w, err, call.Handler)
		return
	}
	if err := runRequest(cx, selected); err != nil {
		failure = h.reportFailure(w, err, call.Handler)
		return
	}

	if call.Method.ServerStream {
		failure = h.serveStream(w, call)
		return
	}
	reply, failure = h.serveUnary(w, call, cx, selected)
}

// serveUnary dispatches a unary call and writes its reply.
//
// The response phase runs before anything is written, so a hook can still
// change the status — and a hook that rejects produces an error response rather
// than a half-written success.
func (h *Handler) serveUnary(w http.ResponseWriter, call *Call, cx *middleware.CallCx, selected middleware.Selected) (*Reply, *apierr.Error) {
	reply, err := h.dispatch.Dispatch(call)
	if err != nil {
		return nil, h.reportFailure(w, err, call.Handler)
	}

	// The handler's status when it named one, else the method's. Resolved
	// before the response phase so a hook sees the status that will be written.
	reply.Status = h.successStatus(call.Method, reply.Status)
	if err := runResponse(cx, selected, reply); err != nil {
		return nil, h.reportFailure(w, err, call.Handler)
	}

	if reply.Header == nil {
		reply.Header = http.Header{}
	}
	h.stampStatus(reply.Header, apierr.OK)
	reply.Write(w)
	return reply, nil
}
