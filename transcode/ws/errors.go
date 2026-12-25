package ws

// errors.go is how a connection ended, and the close codes this package sends.

import (
	"errors"
	"fmt"
)

// Close codes of RFC 6455 7.4.1 that this package sends or the transcoder does.
const (
	CloseNormal         = 1000
	CloseGoingAway      = 1001
	CloseProtocol       = 1002
	CloseUnsupported    = 1003
	CloseInvalidPayload = 1007
	CloseTooBig         = 1009
)

var (
	// ErrClosed is returned by a call on a connection that is closing or torn
	// down.
	ErrClosed = errors.New("ws: connection closed")

	// ErrIdle is how a connection ends when no frame arrived within the idle
	// timeout. The reader has already answered it with Close 1001.
	ErrIdle = errors.New("ws: idle timeout")

	// ErrNotHijackable is returned by [Upgrade] when the response writer cannot
	// give up its connection, as an HTTP/2 stream cannot. Nothing has been
	// written, so the request can still be answered with an HTTP error.
	ErrNotHijackable = errors.New("ws: response writer cannot be hijacked")
)

// CloseError is a Close frame received from the peer, so a client disconnect.
type CloseError struct {
	// Code is the status code of the frame, 0 when it carried none.
	Code int

	// Reason is the text of the frame.
	Reason string
}

// Error implements the error interface.
func (e *CloseError) Error() string { return fmt.Sprintf("ws: peer closed with code %d", e.Code) }

// ProtocolError is a violation the reader found. The reader has already queued
// the Close frame that answers it; Code is that frame's code.
type ProtocolError struct {
	// Code is 1002, 1007 or 1009.
	Code int

	// Reason says what was wrong. It is also the reason of the Close frame.
	Reason string
}

// Error implements the error interface.
func (e *ProtocolError) Error() string {
	return fmt.Sprintf("ws: protocol error %d: %s", e.Code, e.Reason)
}

// protocolError builds a 1002.
func protocolError(reason string) *ProtocolError {
	return &ProtocolError{Code: CloseProtocol, Reason: reason}
}
