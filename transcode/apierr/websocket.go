package apierr

// websocket.go holds the failures of a WebSocket call (protocol 6.4): those
// before the 101, each naming its own status, and those inside an open
// connection, which are reported in a status frame and so name none.

import "net/http"

// socketFailure builds one WebSocket failure with its reason and the method in
// the ErrorInfo.
//
// A failure that arose before a method was chosen, on a channel, names none.
func socketFailure(code Code, message, reason, domain, method string) *Error {
	if method == "" {
		return New(code, message).WithErrorInfo(reason, domain, nil)
	}
	return New(code, message).WithErrorInfo(reason, domain, map[string]string{"method": method})
}

// WebSocketNotSupported reports an upgrade request to a unary method.
func WebSocketNotSupported(domain, method string) *Error {
	return socketFailure(InvalidArgument, "This method is not served over WebSocket.",
		"WEBSOCKET_NOT_SUPPORTED", domain, method).WithHTTP(http.StatusBadRequest)
}

// UpgradeRequired reports a plain HTTP request to a method that is served over
// WebSocket only: 426 with Upgrade on HTTP/1.1, 501 on HTTP/2 and later, where
// a message cannot carry Upgrade (protocol 6.4.2).
func UpgradeRequired(http2 bool, domain, method string) *Error {
	e := socketFailure(Unimplemented, "This method is served over WebSocket only.",
		"UPGRADE_REQUIRED", domain, method)
	if http2 {
		return e.WithHTTP(http.StatusNotImplemented)
	}
	return upgradeHeaders(e.WithHTTP(http.StatusUpgradeRequired))
}

// upgradeHeaders names the protocol to switch to. A sender of Upgrade must also
// list it in Connection, since it is hop-by-hop (RFC 9110 7.8).
func upgradeHeaders(e *Error) *Error {
	return e.WithHeader("Upgrade", "websocket").WithHeader("Connection", "Upgrade")
}

// UpgradeUnavailable reports a connection that cannot be switched, because the
// server or something wrapping its response writer does not allow it.
func UpgradeUnavailable(domain, method string) *Error {
	return socketFailure(Unimplemented, "This connection cannot be upgraded to WebSocket.",
		"WEBSOCKET_UNAVAILABLE", domain, method).WithHTTP(http.StatusNotImplemented)
}

// MalformedHandshake reports an upgrade request that breaks RFC 6455 4.2.1.
func MalformedHandshake(domain, method string) *Error {
	return socketFailure(InvalidArgument, "The WebSocket handshake is malformed.",
		"MALFORMED_HANDSHAKE", domain, method).WithHTTP(http.StatusBadRequest)
}

// UnsupportedWebSocketVersion reports a version other than 13.
func UnsupportedWebSocketVersion(domain, method string) *Error {
	return upgradeHeaders(socketFailure(Unimplemented, "Only WebSocket version 13 is supported.",
		"UNSUPPORTED_WEBSOCKET_VERSION", domain, method).
		WithHTTP(http.StatusUpgradeRequired)).WithHeader("Sec-WebSocket-Version", "13")
}

// SubprotocolNotSupported reports offered subprotocols none of which is a codec.
func SubprotocolNotSupported(domain, method string) *Error {
	return socketFailure(InvalidArgument, "None of the offered subprotocols is supported.",
		"SUBPROTOCOL_NOT_SUPPORTED", domain, method).WithHTTP(http.StatusBadRequest)
}

// MalformedBearer reports a bearer subprotocol that is not valid base64url, or a
// second one.
func MalformedBearer(domain, method string) *Error {
	return socketFailure(InvalidArgument, "The bearer subprotocol is malformed.",
		"MALFORMED_BEARER", domain, method).WithHTTP(http.StatusBadRequest)
}

// OriginNotAllowed reports an Origin that is neither the request's own nor
// allow-listed.
func OriginNotAllowed(domain, method string) *Error {
	return socketFailure(PermissionDenied, "The origin is not allowed.",
		"ORIGIN_NOT_ALLOWED", domain, method).WithHTTP(http.StatusForbidden)
}

// MalformedFrame reports a text frame that is not a JSON object with exactly one
// allowed key.
func MalformedFrame(domain, method string) *Error {
	return socketFailure(InvalidArgument,
		"The frame is not a JSON object with exactly one of the keys \"message\" and \"end\".",
		"MALFORMED_FRAME", domain, method)
}

// MessageAfterEnd reports a frame that arrived after "end".
func MessageAfterEnd(domain, method string) *Error {
	return socketFailure(InvalidArgument, "A frame arrived after \"end\".", "MESSAGE_AFTER_END", domain, method)
}

// UnexpectedMessage reports a request message the method does not take: any
// message when the rule has no body, a second one when it has.
func UnexpectedMessage(hasBody bool, domain, method string) *Error {
	message := "This method takes no request message."
	if hasBody {
		message = "This method takes exactly one request message."
	}
	return socketFailure(InvalidArgument, message, "UNEXPECTED_MESSAGE", domain, method)
}

// MissingMessage reports "end" before the one message a server-streaming
// method needs.
func MissingMessage(domain, method string) *Error {
	return socketFailure(InvalidArgument, "The request ended without a message.", "MISSING_MESSAGE", domain, method)
}

// MissingResponse reports a client-streaming handler that returned OK without
// sending its response.
func MissingResponse(domain, method string) *Error {
	return socketFailure(Internal, "The handler returned no response.", "MISSING_RESPONSE", domain, method)
}

// UnexpectedResponse reports a client-streaming handler that sent a second
// response.
func UnexpectedResponse(domain, method string) *Error {
	return socketFailure(Internal, "The handler sent more than one response.", "UNEXPECTED_RESPONSE", domain, method)
}

// DeadlineExpired reports the deadline of a call over a WebSocket.
func DeadlineExpired(domain, method string) *Error {
	return socketFailure(DeadlineExceeded, "The deadline expired.", "DEADLINE_EXCEEDED", domain, method)
}

// ShuttingDown reports a call ended, or refused, because the server is shutting
// down.
func ShuttingDown(domain, method string) *Error {
	return socketFailure(Unavailable, "The server is shutting down.", "SHUTTING_DOWN", domain, method)
}
