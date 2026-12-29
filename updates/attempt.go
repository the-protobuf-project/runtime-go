package updates

import (
	"errors"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

// CallError is one call that did not get its answer.
type CallError struct {
	Call string    // the name of the method
	Code link.Code // the status, 0 when the call never left
	Text string
	At   time.Time
}

// maxErrors is the most errors that a record keeps: the latest.
const maxErrors = 8

// Attempt is the record of one attempt on one device. It is a value: the
// recorder gets a new one at each change.
type Attempt struct {
	ID     uint32
	State  State  // as the device said last
	Reason Reason // as the device said last

	Outcome       Outcome
	OutcomeReason Reason // why, for a refusal, a failure and a rollback
	Foreign       uint32 // the attempt in the way, for OutcomeForeign

	Offset, Size      int64 // bytes that the device holds, bytes of the image
	From, To, Running Version

	BytesSent int64 // bytes given to the link
	Resent    int64 // of them, bytes that had been sent before
	Segments  int   // uploads begun
	Calls     int   // calls made in all

	// The times are zero until they happened.
	Planned, Offered, FirstByte, LastByte, Verified, Applied, Trial, Ended, Updated time.Time

	Errors     []CallError // the latest 8
	ErrorCount int         // all of them
}

// emit gives a copy of the record to the recorder.
func (r *run) emit() {
	r.rec.Updated = r.h.now()
	out := r.rec
	out.Errors = append([]CallError(nil), r.rec.Errors...)
	r.h.record(out)
}

// failed notes a call that did not get its answer.
func (r *run) failed(call string, err error) {
	e := CallError{Call: call, Text: err.Error(), At: r.h.now()}
	var s *link.StatusError
	if errors.As(err, &s) {
		e.Code = s.Code
	}
	if len(r.rec.Errors) == maxErrors {
		r.rec.Errors = append(r.rec.Errors[:0:0], r.rec.Errors[1:]...)
	}
	r.rec.Errors = append(r.rec.Errors, e)
	r.rec.ErrorCount++
	r.emit()
}

// end closes the record.
func (r *run) end(o Outcome, why Reason) {
	r.rec.Outcome, r.rec.OutcomeReason, r.rec.Ended = o, why, r.h.now()
	r.emit()
}

// stamp sets a time that has not happened yet.
func (r *run) stamp(t *time.Time) {
	if t.IsZero() {
		*t = r.h.now()
	}
}

// read takes what the device says of this attempt into the record.
func (r *run) read(st *Status) {
	a := &st.Attempt
	changed := r.rec.State != a.State || r.rec.Reason != a.Reason
	r.rec.State, r.rec.Reason, r.rec.Offset, r.rec.Size = a.State, a.Reason, a.Offset, a.Size
	r.rec.From, r.rec.To, r.rec.Running = a.From, a.To, st.Device.Running
	if !changed {
		return
	}
	switch a.State {
	case StateReady:
		r.stamp(&r.rec.Verified)
	case StateTrial:
		r.stamp(&r.rec.Trial)
	default:
	}
	r.emit()
}
