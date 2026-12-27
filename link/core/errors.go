package core

import (
	"errors"
	"strings"
)

// Error is a local result of the core: a call that did not do its job and
// sent nothing. The values below are sentinels; compare them with [errors.Is].
// Their codes are those of the C contract (api.md section 2), so a peer
// written in any language prints the same numbers.
type Error struct {
	code int
	name string
}

// Error returns the result as a sentence, for example "link: would block".
func (e *Error) Error() string {
	return "link: " + strings.ToLower(strings.ReplaceAll(e.name, "_", " "))
}

// Name returns the name that the vector files and the interop grammar use,
// for example WOULD_BLOCK.
func (e *Error) Name() string { return e.name }

// Code returns the C result code: -1 for WOULD_BLOCK, -2 for INVALID_ARGUMENT
// and so on down to -13 for UNSUPPORTED.
func (e *Error) Code() int { return e.code }

// The local results. A nil error is OK (code 0).
var (
	// ErrWouldBlock: no free slot or entry, an acknowledged message already
	// in flight on the channel, or no credit. Wait for the CAN_SEND event.
	ErrWouldBlock = &Error{-1, "WOULD_BLOCK"}
	// ErrInvalidArgument: a bad length, channel, flag or deadline, or a
	// handler result that Link cannot use.
	ErrInvalidArgument = &Error{-2, "INVALID_ARGUMENT"}
	// ErrBufferTooSmall: the buffer given to PollSend is smaller than WireUnitSize.
	ErrBufferTooSmall = &Error{-3, "BUFFER_TOO_SMALL"}
	// ErrBadState: the call is not allowed now, for example inside a callback.
	ErrBadState = &Error{-5, "BAD_STATE"}
	// ErrNotOpen: the session is not OPEN (channel 0 needs only ESTABLISHED).
	ErrNotOpen = &Error{-6, "NOT_OPEN"}
	// ErrUnknownID: the id is not usable: above the agreed count, reserved or retired.
	ErrUnknownID = &Error{-7, "UNKNOWN_ID"}
	// ErrTooLarge: the payload is above the peer's max_message or the own slot size.
	ErrTooLarge = &Error{-8, "TOO_LARGE"}
	// ErrNoCodec: there is no codec in common with the peer.
	ErrNoCodec = &Error{-9, "NO_CODEC"}
	// ErrNotFound: no such call at this side.
	ErrNotFound = &Error{-10, "NOT_FOUND"}
	// ErrBusy is a handler result: refused now, the peer may send it again.
	ErrBusy = &Error{-11, "BUSY"}
	// ErrNoHandler is a handler result: nobody handles this id.
	ErrNoHandler = &Error{-12, "NO_HANDLER"}
	// ErrUnsupported: the kind or the feature is not supported, for example
	// streaming when either stream window is 0.
	ErrUnsupported = &Error{-13, "UNSUPPORTED"}
)

// ErrNotImplemented is returned by every function of the skeleton that has no
// body yet. It disappears with the last work package.
var ErrNotImplemented = errors.New("link/core: not implemented")

// Code returns the C result code of err: 0 for nil, the code of a [*Error],
// and -2 (INVALID_ARGUMENT) for any other error.
func Code(err error) int {
	if err == nil {
		return 0
	}
	var e *Error
	if errors.As(err, &e) {
		return e.code
	}
	return ErrInvalidArgument.code
}
