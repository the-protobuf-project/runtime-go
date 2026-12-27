package link

import (
	"context"
	"errors"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// ErrNotImplemented marks a function of the skeleton that has no body yet.
var ErrNotImplemented = errors.New("link: not implemented")

// The local refusals: nothing was sent. They are the sentinels of package core,
// so errors.Is works across the layers. A call that would block waits instead
// and never returns ErrWouldBlock.
var (
	ErrInvalidArgument = core.ErrInvalidArgument // a bad channel, id, deadline, status or length
	ErrNotOpen         = core.ErrNotOpen         // the session is not OPEN
	ErrUnknownID       = core.ErrUnknownID       // the id is not usable: names differ, above the agreed count, retired
	ErrTooLarge        = core.ErrTooLarge        // the payload is above the peer's max_message
	ErrNoCodec         = core.ErrNoCodec         // no codec in common with the peer
	ErrNotFound        = core.ErrNotFound        // no such call
	ErrUnsupported     = core.ErrUnsupported     // streaming when either stream window is 0, or a fact the transport lacks
)

// ErrClosed is returned by every call on a link after Close.
var ErrClosed = errors.New("link: closed")

// Code is a final status of a call: a google.rpc.Code, 0..16 (spec.md section 7.5).
type Code = core.Status

// The codes that Link itself produces or maps.
const (
	CodeOK                 Code = 0
	CodeCancelled          Code = 1  // the caller cancelled; also context.Canceled
	CodeUnknown            Code = 2  // a REPLY carried a reserved status
	CodeInvalidArgument    Code = 3  // the peer: too large or malformed
	CodeDeadlineExceeded   Code = 4  // no reply before the deadline; also context.DeadlineExceeded
	CodeResourceExhausted  Code = 8  // the peer stayed BUSY
	CodeFailedPrecondition Code = 9  // the peer answered NOT_OPEN
	CodeUnimplemented      Code = 12 // the peer: unknown id, no handler or unsupported
	CodeInternal           Code = 13 // the final status of the peer was reserved
	CodeUnavailable        Code = 14 // the session was lost
)

// StatusError is a call or an acknowledged publish that ended with a status
// other than OK, as the peer gave it or as Link made it (deadline, cancel,
// session lost). Detail holds the bytes of an error REPLY.
type StatusError struct {
	Code   Code
	Detail []byte
	Op     string // "publish", "call", "ping" or "stream"
}

// Error describes the failure.
func (e *StatusError) Error() string {
	return fmt.Sprintf("link: %s ended with status %d", e.Op, e.Code)
}

// Is makes errors.Is(err, link.ErrUnavailable) and the like true for a status
// of that code, context.DeadlineExceeded true for DEADLINE_EXCEEDED and
// context.Canceled true for CANCELLED.
func (e *StatusError) Is(target error) bool {
	switch t := target.(type) {
	case *StatusError:
		return t.Code == e.Code
	}
	return (target == context.DeadlineExceeded && e.Code == CodeDeadlineExceeded) ||
		(target == context.Canceled && e.Code == CodeCancelled)
}

// Targets for errors.Is; each matches any [StatusError] of its code.
var (
	ErrUnavailable        error = &StatusError{Code: CodeUnavailable}
	ErrUnimplemented      error = &StatusError{Code: CodeUnimplemented}
	ErrResourceExhausted  error = &StatusError{Code: CodeResourceExhausted}
	ErrFailedPrecondition error = &StatusError{Code: CodeFailedPrecondition}
)
