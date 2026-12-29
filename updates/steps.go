package updates

import (
	"context"
	"errors"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	updatesv1 "github.com/the-protobuf-project/runtime-go/updates/gen/tpp/updates/v1"
)

// codeAlreadyExists is the status of an offer whose id the device knows with another manifest.
const codeAlreadyExists link.Code = 6

// offer hands over the manifest.
func (r *run) offer(ctx context.Context) error {
	r.rec.Calls++
	a, err := r.h.Offer(ctx, r.rel, r.rec.ID, r.opt.Chunk)
	if err != nil {
		var s *link.StatusError
		if errors.As(err, &s) && s.Code == codeAlreadyExists {
			return errOtherManifest(r.rec.ID)
		}
		return r.callFailed(ctx, "OfferUpdate", err)
	}
	if a.Decision == DecisionRefused {
		if notNow(a.Reason) && time.Since(r.begun) < patience {
			return sleep(ctx, retryAfter(a.Retry))
		}
		r.rec.Foreign = a.Current
		r.end(OutcomeRefused, a.Reason)
		return nil
	}
	if a.ChunkSize > 0 && a.ChunkSize <= maxChunk {
		r.chunk = a.ChunkSize
	}
	r.stamp(&r.rec.Offered)
	r.rec.State, r.rec.Offset = a.State, a.Offset
	r.emit()
	return nil
}

// lookBack finds out what became of this attempt, which is no longer the latest of the device.
func (r *run) lookBack(ctx context.Context) error {
	r.rec.Calls++
	past, err := r.h.History(ctx, 8)
	if err != nil {
		return r.callFailed(ctx, "ReplayUpdateAttempts", err)
	}
	for i := range past {
		if past[i].ID == r.rec.ID && past[i].State.Ended() {
			r.rec.State, r.rec.Reason = past[i].State, past[i].Reason
			r.over(&past[i])
			return nil
		}
	}
	r.end(OutcomeLost, ReasonNone)
	return nil
}

// over closes the record with the end that the device gives.
func (r *run) over(a *AttemptStatus) {
	switch {
	case a.State == StateConfirmed:
		r.end(OutcomeConfirmed, a.Reason)
	case a.State == StateRolledBack:
		r.end(OutcomeRolledBack, a.Reason)
	case a.Reason == ReasonCancelled:
		r.end(OutcomeCancelled, a.Reason)
	default:
		r.end(OutcomeFailed, a.Reason)
	}
}

// follow does the step that the state of this attempt asks for.
func (r *run) follow(ctx context.Context, a *AttemptStatus) error {
	if a.State.Ended() {
		r.over(a)
		return nil
	}
	switch a.State {
	case StateOffered, StateDownloading:
		if r.stalled(a.Offset) {
			r.end(OutcomeStalled, ReasonNone)
			return nil
		}
		if err := r.upload(ctx, a.Offset); err != nil {
			return err
		}
		return r.pause(ctx, r.opt.Poll/5) // the last chunks are still being written
	case StateReady:
		if r.opt.NoApply {
			r.end(OutcomeReady, ReasonNone)
			return nil
		}
		return r.apply(ctx)
	case StateTrial:
		return r.trial(ctx)
	default:
		return r.pause(ctx, r.opt.Poll)
	}
}

// apply asks for the restart. The device stays ready while it reads the image
// back; asking again costs nothing and finds a device that lost the request in a
// restart.
func (r *run) apply(ctx context.Context) error {
	r.rec.Calls++
	a, err := r.h.Apply(ctx, r.rec.ID, r.opt.RebootDelay)
	if err != nil {
		return r.callFailed(ctx, "ApplyUpdate", err)
	}
	if a.Decision == DecisionRefused {
		if notNow(a.Reason) {
			return sleep(ctx, retryAfter(a.Retry))
		}
		r.end(OutcomeFailed, a.Reason)
		return nil
	}
	if r.rec.Applied.IsZero() {
		r.stamp(&r.rec.Applied)
		r.emit()
	}
	return r.pause(ctx, r.opt.Poll/5)
}

// trial confirms or reverts, as the run was asked.
func (r *run) trial(ctx context.Context) error {
	name, act := "ConfirmUpdate", r.h.Confirm
	switch r.opt.Trial {
	case TrialLeave:
		r.end(OutcomeTrial, ReasonNone)
		return nil
	case TrialRevert:
		name, act = "RevertUpdate", r.h.Revert
	default:
	}
	r.rec.Calls++
	state, err := act(ctx, r.rec.ID)
	if err != nil {
		return r.callFailed(ctx, name, err)
	}
	if state != StateTrial {
		return nil // over: the next look closes the record
	}
	return r.pause(ctx, r.opt.Poll)
}

// notNow reports whether a refusal is about the moment and not about the release.
func notNow(why Reason) bool { return why == ReasonBusy || why == ReasonBatteryLow }

// pause waits for d, or for a change of state that the device tells.
func (r *run) pause(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-r.wake:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// listen makes a change of state that the device tells end a pause early.
func (r *run) listen(ctx context.Context) error {
	events, err := link.Subscribe[*updatesv1.PublishUpdateEventRequest](ctx, r.h.l, r.h.table.Event)
	if err != nil {
		return err
	}
	go func() {
		for range events {
			select {
			case r.wake <- struct{}{}:
			default:
			}
		}
	}()
	return nil
}
