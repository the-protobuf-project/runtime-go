package vec

import (
	"errors"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// results are the RESULT names of vectors.md and the core error each one is.
var results = map[string]error{
	"OK": nil, "WOULD_BLOCK": core.ErrWouldBlock, "NOT_OPEN": core.ErrNotOpen, "TOO_LARGE": core.ErrTooLarge,
	"UNKNOWN_ID": core.ErrUnknownID, "NO_CODEC": core.ErrNoCodec, "INVALID_ARGUMENT": core.ErrInvalidArgument,
	"NOT_FOUND": core.ErrNotFound, "BUSY": core.ErrBusy, "NO_HANDLER": core.ErrNoHandler,
	"UNSUPPORTED": core.ErrUnsupported,
}

// resultName parses a RESULT token. For a handler the name MALFORMED is
// accepted and means INVALID_ARGUMENT (vectors.md section 2).
func resultName(tokens []string, handler bool) (string, error) {
	if len(tokens) != 1 {
		return "", fmt.Errorf("expected one RESULT, found %d tokens", len(tokens))
	}
	name := tokens[0]
	if handler && name == "MALFORMED" {
		return "INVALID_ARGUMENT", nil
	}
	if _, ok := results[name]; !ok {
		return "", fmt.Errorf("not a RESULT of linkvec 1: %q", name)
	}
	return name, nil
}

// nameOf is the RESULT name of what a core call returned. An error that is not
// one of the results of the core keeps its text; core.ErrNotImplemented is
// reported by the caller as a skip before the names are compared.
func nameOf(err error) string {
	var e *core.Error
	switch {
	case err == nil:
		return "OK"
	case errors.As(err, &e):
		return e.Name()
	}
	return "error: " + err.Error()
}

// counterNames are the 35 counters of spec 3.6 as the files write them, in the
// order of core.Counter.
var counterNames = [core.NumCounters]string{
	"BAD_FORMAT", "BAD_TYPE", "RESERVED_FLAG", "TRUNCATED", "BAD_VARINT", "BAD_FRAGMENT", "BAD_HELLO", "CRC", "COBS",
	"FRAME_TOO_LONG", "EMPTY_FRAME", "OVERSIZE", "NOT_ESTABLISHED", "STALE_SEQ", "GAP", "NO_SLOT", "NO_CHANNEL",
	"UNSOLICITED_ACK", "BAD_ACK", "PROTOCOL", "REFUSED_NOT_OPEN", "REFUSED_UNKNOWN_ID", "REFUSED_UNSUPPORTED",
	"REFUSED_NO_HANDLER", "REFUSED_MALFORMED", "REFUSED_TOO_LARGE", "REFUSED_BUSY", "HANDLER_BAD_RESULT",
	"PACKETS_IN", "PACKETS_OUT", "RETRANSMITS", "SESSIONS_OPENED", "SESSIONS_LOST", "WOULD_BLOCK", "CALLS_EXPIRED",
}

// securityCounters exist only in a build with security; this build counts none.
var securityCounters = map[string]bool{"PLAIN": true, "NO_KEYS": true, "REPLAY": true, "AUTH": true}

// counterByName finds a counter by its name in the files.
func counterByName(name string) (c core.Counter, ok bool) {
	for i, n := range &counterNames {
		if n == name {
			return core.Counter(i), true
		}
	}
	return 0, false
}

// eventNames are the events of the files; the two security events are named so
// that the files parse, and never occur in a build without security.
var eventNames = map[core.EventCode]string{
	core.EventOpen: "OPEN", core.EventLost: "SESSION_LOST", core.EventCanSend: "CAN_SEND",
	core.EventNamesDiffer: "NAMES_DIFFER", core.EventSchemasDiffer: "SCHEMAS_DIFFER",
	core.EventIncompatible: "INCOMPATIBLE_VERSION", core.EventNoCodec: "NO_COMMON_CODEC",
	core.EventNotOpen: "ESTABLISHED_NOT_OPEN", core.EventCallCancelled: "CALL_CANCELLED",
	core.EventCallExpired: "CALL_EXPIRED", core.EventRequestEnd: "REQUEST_END", core.EventStreamFailed: "STREAM_FAILED",
}

var knownEvents = map[string]bool{"SECURITY_REFUSED": true, "SECURITY_DIFFERS": true}

func init() {
	for _, n := range eventNames {
		knownEvents[n] = true
	}
}

var lostCauses = map[core.LostCause]string{
	core.LostRetries: "RETRIES", core.LostCloseReceived: "CLOSE_RECEIVED", core.LostPeerRestart: "PEER_RESTART",
	core.LostTransportDown: "TRANSPORT_DOWN", core.LostSetupTimeout: "SETUP_TIMEOUT", core.LostMTU: "MTU",
}

var ackStatuses = []string{"OK", "BUSY", "TOO_LARGE", "UNKNOWN_ID", "UNSUPPORTED", "NOT_OPEN", "NO_HANDLER", "MALFORMED"}

// eventArg renders the argument of an event as a vector writes it: the name of
// a cause or of an ACK status, else a decimal number.
func eventArg(e core.Event) string {
	switch e.Code {
	case core.EventLost:
		if n, ok := lostCauses[core.LostCause(e.Arg)]; ok {
			return n
		}
	case core.EventNotOpen:
		if e.Arg >= 0 && int(e.Arg) < len(ackStatuses) {
			return ackStatuses[e.Arg]
		}
	}
	return fmt.Sprint(e.Arg)
}
