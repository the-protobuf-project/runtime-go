package linktelemetry

import "github.com/the-protobuf-project/runtime-go/telemetry"

// outcomeOf maps a Link status (spec.md 7.5, the numbers of google.rpc.Code) to
// an outcome of the telemetry contracts.
func outcomeOf(status uint8) telemetry.Outcome {
	switch status {
	case 0:
		return telemetry.OutcomeOK
	case 1:
		return telemetry.OutcomeCancelled
	case 3:
		return telemetry.OutcomeInvalid
	case 4:
		return telemetry.OutcomeTimeout
	case 5:
		return telemetry.OutcomeNotFound
	case 6:
		return telemetry.OutcomeConflict
	case 12:
		return telemetry.OutcomeUnsupported
	case 14:
		return telemetry.OutcomeClosed
	}
	return telemetry.OutcomeError
}

// statusName is the name of a Link status for the attribute link.status.
func statusName(status uint8) string {
	names := [...]string{"OK", "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED", "NOT_FOUND",
		"ALREADY_EXISTS", "PERMISSION_DENIED", "RESOURCE_EXHAUSTED", "FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE",
		"UNIMPLEMENTED", "INTERNAL", "UNAVAILABLE", "DATA_LOSS", "UNAUTHENTICATED"}
	if int(status) < len(names) {
		return names[status]
	}
	return "UNKNOWN"
}
