package transcode

// statusheaders.go writes failures and stamps the gRPC status headers on
// non-streaming responses (protocol 5.2).

import (
	"net/http"
	"strconv"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
)

// stampStatus sets Grpc-Status and Grpc-Status-Name unless they are off.
func (h *Handler) stampStatus(header http.Header, code apierr.Code) {
	if !h.table.StatusHeaders() {
		return
	}
	header.Set("Grpc-Status", strconv.Itoa(int(code)))
	header.Set("Grpc-Status-Name", code.String())
}

// failureReply renders a resolved failure as a response with the status
// headers.
func (h *Handler) failureReply(failure *apierr.Error) *Reply {
	reply, effective := errorReply(failure)
	h.stampStatus(reply.Header, effective.Code)
	return reply
}

// writeFailure writes a resolved failure.
func (h *Handler) writeFailure(w http.ResponseWriter, failure *apierr.Error) {
	h.failureReply(failure).Write(w)
}

// reportFailure resolves and writes a failure that arose after the method with
// the given handler index was chosen; an index the table does not hold means no
// method, so no override. It returns the resolved failure.
func (h *Handler) reportFailure(w http.ResponseWriter, err error, handler int) *apierr.Error {
	var failure *apierr.Error
	if method, ok := h.table.Method(handler); ok {
		failure = h.failure(err, &method)
	} else {
		failure = h.failure(err, nil)
	}
	h.writeFailure(w, failure)
	return failure
}
