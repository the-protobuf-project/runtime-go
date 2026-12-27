package core

// The final statuses of a call (spec.md section 7.5), numbered as
// google.rpc.Code.
const (
	StatusOK                Status = 0
	StatusCancelled         Status = 1
	StatusUnknown           Status = 2
	StatusInvalidArgument   Status = 3
	StatusDeadlineExceeded  Status = 4
	StatusNotFound          Status = 5
	StatusAlreadyExists     Status = 6
	StatusPermissionDenied  Status = 7
	StatusResourceExhausted Status = 8
	StatusFailedPrecond     Status = 9
	StatusAborted           Status = 10
	StatusOutOfRange        Status = 11
	StatusUnimplemented     Status = 12
	StatusInternal          Status = 13
	StatusUnavailable       Status = 14
	StatusDataLoss          Status = 15
	StatusUnauthenticated   Status = 16
)

// The final statuses of an ACK (spec.md section 3.3).
const (
	ackOK = iota
	ackBusy
	ackTooLarge
	ackUnknownID
	ackUnsupported
	ackNotOpen
	ackNoHandler
	ackMalformed
	ackAuth // the status of a SECURE message that did not verify (spec.md section 10.3)
)

// outcomeLost is the outcome of a message whose session was lost.
const outcomeLost = -1

// completionStatus maps the outcome of a message to the status of its
// completion (spec.md section 7.5).
func completionStatus(outcome int) Status {
	switch outcome {
	case ackOK:
		return StatusOK
	case ackBusy:
		return StatusResourceExhausted
	case ackTooLarge, ackMalformed:
		return StatusInvalidArgument
	case ackUnknownID, ackNoHandler, ackUnsupported:
		return StatusUnimplemented
	case ackNotOpen:
		return StatusFailedPrecond
	case outcomeLost:
		return StatusUnavailable
	}
	return StatusInternal
}

// refusedCounter maps a refusing ACK status to its counter.
var refusedCounter = [...]Counter{
	ackAuth: DropAuth, ackBusy: RefusedBusy, ackTooLarge: RefusedTooLarge, ackUnknownID: RefusedUnknownID,
	ackUnsupported: RefusedUnsupported, ackNotOpen: RefusedNotOpen, ackNoHandler: RefusedNoHandler,
	ackMalformed: RefusedMalformed,
}
