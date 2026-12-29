package updates

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

// Trial says what a run does when the new image runs on trial.
type Trial uint8

// What a run does in the trial.
const (
	TrialConfirm Trial = iota // keep the new image
	TrialRevert               // go back to the old image
	TrialLeave                // end the run with OutcomeTrial and leave it to the caller
)

// RunOptions are the choices of a run. The zero value sends, applies and confirms.
type RunOptions struct {
	NoApply     bool          // end with OutcomeReady when the image is on the device
	Trial       Trial         // what to do in the trial
	Chunk       int           // a wish for the chunk size: a multiple of 16, at most 240
	RebootDelay time.Duration // the pause of the device before its restart; 0: its own
	Connect     time.Duration // the longest wait for a session, 60 s by default: then OutcomeUnreachable
	Segment     time.Duration // the longest upload call, 2 minutes by default; the next goes on where it ended
	Poll        time.Duration // the pause between two looks at a device that works, 500 ms by default
}

// withDefaults fills what was left out, and refuses what no device takes.
func (o RunOptions) withDefaults() (RunOptions, error) {
	if o.Chunk < 0 || o.Chunk > maxChunk || o.Chunk%16 != 0 || o.RebootDelay < 0 || o.RebootDelay > time.Minute || o.Trial > TrialLeave {
		return o, link.ErrInvalidArgument
	}
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&o.Connect, time.Minute)
	def(&o.Segment, 2*time.Minute)
	def(&o.Poll, 500*time.Millisecond)
	return o, nil
}

// The limits that a run has without an option.
const (
	patience     = 10 * time.Minute // how long an offer is repeated to a device that says "not now"
	maxFailures  = 200              // status reads in a row without an answer
	maxDenials   = 5                // "I have no such service" in a row: one may come from a session just cut
	afterFailure = 250 * time.Millisecond
)

// run is one Run.
type run struct {
	h     *Host
	rel   *Release
	opt   RunOptions
	rec   Attempt
	wake  chan struct{} // the device told a change of state
	begun time.Time

	chunk      int
	high       int64 // the end of the bytes ever sent
	from, sent int64 // the last upload: where the device was, and the bytes sent
	idle       int   // uploads in a row that brought nothing
	failures   int
	denials    int
}

// Run brings the release to the device as attempt id, whatever has happened to
// that attempt before, until it has an outcome. The record says how it ended; a
// refusal, a failure and a rollback are outcomes and not errors. The error is
// that of ctx, of the image, of a closed link, or of an attempt id that the
// device knows with another manifest. When ctx ends, the device keeps the
// attempt, and a later Run with the same id goes on.
func (h *Host) Run(ctx context.Context, rel *Release, id uint32, opt RunOptions) (Attempt, error) {
	opt, err := opt.withDefaults()
	if err != nil || rel == nil || id == 0 {
		return Attempt{}, link.ErrInvalidArgument
	}
	if !h.running.TryLock() {
		return Attempt{}, ErrRunning
	}
	defer h.running.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r := &run{h: h, rel: rel, opt: opt, begun: time.Now(), chunk: defaultChunk, wake: make(chan struct{}, 1)}
	if opt.Chunk != 0 {
		r.chunk = opt.Chunk
	}
	if err := r.listen(ctx); err != nil {
		return Attempt{}, err
	}
	m := rel.manifest
	r.rec = Attempt{ID: id, Size: int64(m.ImageSize), To: m.Version, Planned: h.now()}
	r.emit()
	for r.rec.Outcome == OutcomeNone {
		if err := r.step(ctx); err != nil {
			return r.rec, err
		}
	}
	return r.rec, nil
}

// step reads the device and does the one thing that follows.
func (r *run) step(ctx context.Context) error {
	if err := r.open(ctx); err != nil || r.rec.Outcome != OutcomeNone {
		return err
	}
	r.rec.Calls++
	st, err := r.h.Status(ctx, 0)
	if err != nil {
		if r.failures++; r.failures > maxFailures {
			r.end(OutcomeUnreachable, ReasonNone)
			return nil
		}
		return r.callFailed(ctx, "InspectUpdateStatus", err)
	}
	r.failures, r.denials = 0, 0
	if st.Attempt.ID != r.rec.ID {
		return r.other(ctx, &st.Attempt)
	}
	r.stamp(&r.rec.Offered) // taken up: an earlier run offered it
	r.read(&st)
	return r.follow(ctx, &st.Attempt)
}

// open waits for the session, up to the limit of the run.
func (r *run) open(ctx context.Context) error {
	wait, cancel := context.WithTimeout(ctx, r.opt.Connect)
	defer cancel()
	err := r.h.l.WaitOpen(wait)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, link.ErrClosed) {
		return err
	}
	r.end(OutcomeUnreachable, ReasonNone)
	return nil
}

// other is a device whose latest attempt is not this one: ours is new, or over, or another's is in the way.
func (r *run) other(ctx context.Context, a *AttemptStatus) error {
	switch {
	case a.ID != 0 && a.State != StateIdle && !a.State.Ended():
		r.rec.Foreign = a.ID
		r.end(OutcomeForeign, ReasonNone)
		return nil
	case !r.rec.Offered.IsZero():
		return r.lookBack(ctx)
	}
	return r.offer(ctx)
}

// callFailed notes a failed call and pauses, unless a repeat cannot help.
func (r *run) callFailed(ctx context.Context, call string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, link.ErrClosed) {
		return err
	}
	r.failed(call, err)
	if errors.Is(err, link.ErrUnimplemented) || errors.Is(err, link.ErrUnsupported) || errors.Is(err, link.ErrUnknownID) || errors.Is(err, link.ErrNoCodec) {
		if r.denials++; r.denials >= maxDenials {
			r.end(OutcomeUnsupported, ReasonNone)
			return nil
		}
	}
	return sleep(ctx, afterFailure)
}

// errOtherManifest is an attempt id used twice.
func errOtherManifest(id uint32) error {
	return fmt.Errorf("updates: the device knows attempt %d with another manifest: use a new id", id)
}
