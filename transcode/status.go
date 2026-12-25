package transcode

// status.go resolves the status of a call from its method's status table
// (protocol 5.2). The runtime reads the numbers a generated table carries and
// never http.yaml.

import (
	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/route"
)

// defaultStatus and defaultClose are the mappings of protocol 5.2 and 6.4.8, used
// by a route table with none of its own and to fill an entry one leaves at zero.
var defaultStatus, defaultClose = func() (status, closing route.CodeTable) {
	for i := range status {
		status[i] = uint16(apierr.Code(i).HTTPStatus())
		closing[i] = uint16(4000 + i)
	}
	closing[0] = 1000
	return status, closing
}()

// CallStatus is everything a transport needs to report how a call ended.
type CallStatus struct {
	// Code is the gRPC code, OK for a call that succeeded.
	Code apierr.Code

	// HTTP is the HTTP status the call has or would have had: the success
	// status for OK, the resolved status of the failure otherwise.
	HTTP int

	// Close is the WebSocket close code (protocol 6.4.8) of the method's table,
	// 1000 for OK.
	Close int

	// Error is the protocol 5.1 error object with HTTP resolved, so its envelope
	// "code" is HTTP. Nil for OK.
	Error *apierr.Error
}

// Status gives, for a method and the error that ended its call (nil for none),
// the gRPC code, the HTTP status, the close code and the error object.
//
// A status the handler named explicitly on a successful reply is not known
// here; the success status is the method's override or the table default.
func (h *Handler) Status(method route.Method, err error) CallStatus {
	return h.statusOf(&method, err)
}

// statusOf is [Handler.Status] for a call that may have no method yet: a channel
// whose open was refused before its path was routed. Such a failure follows no
// override (protocol 5.2).
func (h *Handler) statusOf(method *route.Method, err error) CallStatus {
	var chosen route.Method
	if method != nil {
		chosen = *method
	}
	closing := tableOf(h.table.CloseCodes(), chosen, defaultClose)
	if err == nil {
		return CallStatus{
			Code:  apierr.OK,
			HTTP:  h.successStatus(chosen, 0),
			Close: int(pick(closing[0], defaultClose[0])),
		}
	}
	failure := h.failure(err, method)
	index := codeIndex(failure.Code)
	return CallStatus{
		Code:  failure.Code,
		HTTP:  failure.HTTP,
		Close: int(pick(closing[index], defaultClose[index])),
		Error: failure,
	}
}

// failure normalizes an error and resolves its HTTP status. A nil method means
// the failure arose before a method was chosen (a routing failure), so no
// override applies (protocol 5.2).
func (h *Handler) failure(err error, method *route.Method) *apierr.Error {
	normalized := h.asAPIError(err)
	resolved := *normalized
	resolved.HTTP = h.resolveHTTP(normalized, method)
	return &resolved
}

// resolveHTTP picks the status of a failure: the one named in code, then the
// method's table, then the default.
func (h *Handler) resolveHTTP(failure *apierr.Error, method *route.Method) int {
	index := codeIndex(failure.Code)
	if status, named := failure.NamedHTTP(); named {
		if status >= 400 && status <= 599 {
			return status
		}
		// A false 2xx (or a status no client can read) set in code on a failed
		// call: ignored, and the next status in the order is used.
		h.options.Logger.Warn("ignoring a status set on a failed call",
			"status", status, "code", failure.Code.String())
	}
	if method != nil {
		status := tableOf(h.table.Statuses(), *method, defaultStatus)[index]
		if status >= 400 && status <= 599 {
			return int(status)
		}
	}
	return int(defaultStatus[index])
}

// tableOf returns the table of a method, or fallback when there are none.
func tableOf(tables []route.CodeTable, method route.Method, fallback route.CodeTable) route.CodeTable {
	if len(tables) == 0 {
		return fallback
	}
	index := int(method.Status)
	if index >= len(tables) {
		index = 0
	}
	return tables[index]
}

// successStatus is the success status of a call: the one the handler named
// (0 for none), else the method's override, else the table's default.
func (h *Handler) successStatus(method route.Method, explicit int) int {
	switch {
	case explicit != 0:
		return explicit
	case method.Success != 0:
		return int(method.Success)
	}
	return int(pick(tableOf(h.table.Statuses(), method, defaultStatus)[0], defaultStatus[0]))
}

// codeIndex is the table index of an error code; a code outside 1..16 is
// UNKNOWN, so an error never indexes the success entry.
func codeIndex(code apierr.Code) int {
	if code < 1 || code > 16 {
		return int(apierr.Unknown)
	}
	return int(code)
}

// pick returns value, or fallback when value is zero.
func pick(value, fallback uint16) uint16 {
	if value == 0 {
		return fallback
	}
	return value
}
