package transcode

// websocket_call.go builds the call of an upgrade request.

import (
	"net/http"
	"strings"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/middleware"
	"github.com/the-protobuf-project/runtime-go/transcode/route"
)

// hopByHop are the headers of protocol 7 that never become metadata.
var hopByHop = map[string]bool{
	"connection": true, "keep-alive": true, "proxy-authenticate": true,
	"proxy-authorization": true, "te": true, "trailer": true,
	"transfer-encoding": true, "upgrade": true,
}

// newSocketCall resolves an upgrade request into a [Call]: captures and query
// as protocol 2 has them. There is no body yet and no negotiation: the
// subprotocol chose the codec, and ?alt=, Accept and Content-Type are ignored.
func (h *Handler) newSocketCall(r *http.Request, resolved *route.Resolution, method route.Method, up upgrade) (*Call, error) {
	return h.bindSocketCall(socketRequest(r, up.bearer), resolved, method, up)
}

// bindSocketCall is [Handler.newSocketCall] for a request that has been made
// ready as socketRequest does: a channel makes its own from the upgrade request
// and what its open says.
func (h *Handler) bindSocketCall(request *http.Request, resolved *route.Resolution, method route.Method, up upgrade) (*Call, error) {
	r := request
	captures, err := resolved.Captures()
	if err != nil {
		return nil, malformedPath(err, h.domain, method.FullName)
	}
	query, reserved := parseQuery(r.URL.RawQuery)
	if reserved != "" {
		return nil, apierr.ReservedQueryParameter(reserved, h.domain, method.FullName)
	}

	match := h.headers.Incoming
	cx := &middleware.RouteCx{
		Ctx:      request.Context(),
		Request:  request,
		Method:   method,
		Template: resolved.Route.Template,
		Captures: captures,
		Peer:     r.RemoteAddr,
		Metadata: middleware.MetadataFromHeaders(request.Header, func(name string) (string, bool) {
			lower := strings.ToLower(name)
			if strings.HasPrefix(lower, "sec-websocket-") || hopByHop[lower] {
				return "", false
			}
			return match(name)
		}),
	}
	return &Call{
		Request:       request,
		cx:            cx,
		started:       time.Now(),
		Method:        method,
		Handler:       resolved.Route.Handler,
		Route:         resolved.Route,
		Path:          captures,
		Query:         query,
		RequestCodec:  up.entry,
		ResponseCodec: up.entry,
		Domain:        h.domain,
	}, nil
}

// socketRequest is the request as middleware sees it: without the Sec-WebSocket
// headers, which carry the bearer token among the subprotocols and are never
// logged, and with the token as an Authorization header when the request has
// none (protocol 6.4.11).
func socketRequest(r *http.Request, bearer string) *http.Request {
	request := r.Clone(r.Context())
	for name := range request.Header {
		if strings.HasPrefix(strings.ToLower(name), "sec-websocket-") {
			delete(request.Header, name)
		}
	}
	if bearer != "" && request.Header.Get("Authorization") == "" {
		request.Header.Set("Authorization", "Bearer "+bearer)
	}
	return request
}
