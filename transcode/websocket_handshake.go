package transcode

// websocket_handshake.go holds the checks that come before the 101 and need
// only the request (protocol 6.4.3 steps 2 to 4): the handshake headers, the
// Origin, and the subprotocol with its bearer token.

import (
	"encoding/base64"
	"net/http"
	"net/url"
	"strings"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/codec"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// The subprotocols of protocol 6.4.4 and 6.4.11.
const (
	protocolJSON   = "transcode.v1.json"
	protocolProto  = "transcode.v1.proto"
	protocolBearer = "transcode.v1.bearer."

	// protocolChannels is the subprotocol of a connection of channels (protocol
	// 6.5.1). Its messages are text, in the JSON mapping.
	protocolChannels = "transcode.v1.channels.json"
)

// upgrade is what the pre-101 checks decided.
type upgrade struct {
	// key is the Sec-WebSocket-Key, for the accept value.
	key string

	// protocol is the one subprotocol to answer with, "" for none.
	protocol string

	// entry is the codec the subprotocol names.
	entry *codec.Entry

	// binary is whether messages are protobuf, in binary frames.
	binary bool

	// bearer is the token of a bearer subprotocol, "" for none.
	bearer string
}

// checkHandshake is step 2: the headers RFC 6455 4.2.1 requires.
func (h *Handler) checkHandshake(r *http.Request, method string) (string, error) {
	keys, versions := r.Header.Values("Sec-WebSocket-Key"), r.Header.Values("Sec-WebSocket-Version")
	if !ws.HasToken(r.Header, "Connection", "upgrade") || len(keys) != 1 ||
		strings.TrimSpace(keys[0]) == "" || len(versions) != 1 {
		return "", apierr.MalformedHandshake(h.domain, method)
	}
	if strings.TrimSpace(versions[0]) != "13" {
		return "", apierr.UnsupportedWebSocketVersion(h.domain, method)
	}
	return strings.TrimSpace(keys[0]), nil
}

// checkOrigin is step 3: a request with an Origin must be from this host or an
// allowed origin, or any page could open a socket with the user's cookies.
func (h *Handler) checkOrigin(r *http.Request, method string) error {
	origins := r.Header.Values("Origin")
	if len(origins) == 0 {
		return nil
	}
	if len(origins) == 1 && h.originAllowed(origins[0], r) {
		return nil
	}
	return apierr.OriginNotAllowed(h.domain, method)
}

// originAllowed reports whether an origin is allow-listed or the request's own.
func (h *Handler) originAllowed(origin string, r *http.Request) bool {
	for _, allowed := range h.options.WebSocket.AllowedOrigins {
		if strings.EqualFold(strings.TrimRight(allowed, "/"), origin) {
			return true
		}
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return false // "null" and anything that is not an origin.
	}
	// A Host without a port means the default of the origin's scheme, not of
	// this connection's: behind a proxy that ends TLS the two differ.
	return strings.EqualFold(hostPort(u.Scheme, u.Host), hostPort(u.Scheme, r.Host))
}

// hostPort drops the port when it is the default of the scheme, so
// "example.com" and "example.com:443" are the same host under https.
func hostPort(scheme, host string) string {
	port := map[string]string{"http": ":80", "https": ":443"}[scheme]
	return strings.TrimSuffix(host, port)
}

// chooseProtocol is step 4: the codec by subprotocol, and a bearer token.
//
// The codec is chosen first, so that a bearer offered alone is a missing codec
// before it is a malformed token.
func (h *Handler) chooseProtocol(r *http.Request, method string) (upgrade, error) {
	offered := ws.Tokens(r.Header, "Sec-WebSocket-Protocol")
	var up upgrade
	if len(offered) == 0 {
		up.entry = h.codecs.ByName("json")
		return up, h.needCodec(up.entry, method)
	}

	for _, token := range offered {
		if entry, binary := h.codecFor(token); entry != nil {
			up.protocol, up.entry, up.binary = token, entry, binary
			break
		}
	}
	if up.entry == nil {
		return up, apierr.SubprotocolNotSupported(h.domain, method)
	}

	var err error
	up.bearer, err = h.bearerOf(offered, method)
	return up, err
}

// bearerOf is the token of a bearer subprotocol among the offered ones, "" for
// none. A second one, or one that is not base64url of something that can be a
// header value, is malformed.
func (h *Handler) bearerOf(offered []string, method string) (string, error) {
	token := ""
	for _, offer := range offered {
		encoded, isBearer := strings.CutPrefix(offer, protocolBearer)
		if !isBearer {
			continue
		}
		decoded, err := base64.RawURLEncoding.DecodeString(encoded)
		if token != "" || err != nil || len(decoded) == 0 || !headerValue(decoded) {
			return "", apierr.MalformedBearer(h.domain, method)
		}
		token = string(decoded)
	}
	return token, nil
}

// headerValue reports whether bytes may stand in a header value (RFC 9110 5.5).
// The token becomes one, and a line break in it would be another header to
// anything that writes the metadata out.
func headerValue(b []byte) bool {
	for _, c := range b {
		if (c < 0x20 && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
}

// codecFor is the codec a subprotocol token names, if this table has it.
// transcode.v1.proto is never chosen by a table without a proto codec.
func (h *Handler) codecFor(token string) (*codec.Entry, bool) {
	switch token {
	case protocolJSON:
		return h.codecs.ByName("json"), false
	case protocolProto:
		return h.codecs.ByName("proto"), true
	}
	return nil, false
}

// needCodec is UNIMPLEMENTED for a table with no JSON codec, which the default
// of a client that offers nothing is.
func (h *Handler) needCodec(entry *codec.Entry, method string) error {
	if entry != nil {
		return nil
	}
	return apierr.New(apierr.Unimplemented, "This transcoder has no JSON codec.").
		WithErrorInfo("UNIMPLEMENTED", h.domain, map[string]string{"method": method})
}
