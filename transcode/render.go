package transcode

// render.go turns a failure into a response, and catches the ones nothing else
// did.

import (
	"errors"
	"net/http"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/route"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// renderError writes a failure that arose before a method was chosen, or that
// names its own status, as an AIP-193 response. No override applies to it
// (protocol 5.2).
func (h *Handler) renderError(w http.ResponseWriter, err error) {
	h.writeFailure(w, h.failure(err, nil))
}

// asAPIError normalizes any error into an [*apierr.Error].
//
// An error the transcoder cannot classify becomes an INTERNAL with a generic
// message: its text may name a table, a host, or a query, and a caller who
// cannot act on the detail should not receive it. The original is logged
// instead, where an operator can.
func (h *Handler) asAPIError(err error) *apierr.Error {
	var failure *apierr.Error
	if !errors.As(err, &failure) && errors.Is(err, ws.ErrClosed) {
		// What a send returns once the client has left: its doing, and no fault
		// for an operator to look at.
		failure = apierr.New(apierr.Cancelled, "The client went away.")
	}
	if failure == nil {
		h.options.Logger.Error("unclassified handler error", "error", err)
		failure = apierr.New(apierr.Internal, "Internal error.")
	}

	failure = failure.EnsureErrorInfo(h.domain)
	if !h.options.ExposeDebugInfo {
		failure = failure.StripDebugInfo()
	}
	return failure
}

// malformedPath renders a capture that could not be percent-decoded.
//
// A 400 naming the field rather than a 404: the path matched a route, and the
// value is what is wrong. Telling a caller "not found" would send them looking
// for a resource when the fix is to fix their encoding.
func malformedPath(err error, domain, method string) *apierr.Error {
	var captureErr *route.CaptureError
	if errors.As(err, &captureErr) {
		return apierr.MalformedPath(captureErr.Field, captureErr.Err.Description(), domain, method)
	}
	return apierr.MalformedPath("", err.Error(), domain, method)
}

// recoverPanic renders a panicked handler as an ordinary 500.
//
// http.ErrAbortHandler is re-panicked rather than caught: it is how a handler
// asks for the response to be terminated abnormally, which is exactly what a
// stream that failed after committing needs. Catching it here would convert
// that deliberate truncation into a clean close, which is the lie this whole
// design exists to prevent.
func (h *Handler) recoverPanic(w http.ResponseWriter) {
	recovered := recover()
	if recovered == nil {
		return
	}
	if err, ok := recovered.(error); ok && errors.Is(err, http.ErrAbortHandler) {
		panic(recovered)
	}

	h.options.Logger.Error("handler panicked", "panic", recovered)
	// The payload never reaches the client, and the connection is not dropped:
	// an unwind in one handler is not a reason to fail every in-flight request
	// sharing that connection.
	h.writeFailure(w, h.failure(apierr.Panicked(h.domain, ""), nil))
}
