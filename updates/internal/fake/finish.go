package fake

import (
	"context"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/updates"
	updatesv1 "github.com/the-protobuf-project/runtime-go/updates/gen/tpp/updates/v1"
)

func (d *Device) apply(_ context.Context, q *updatesv1.ApplyUpdateRequest) (*updatesv1.ApplyUpdateResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	a := d.find(q.GetAttemptId())
	if a == nil {
		return nil, status(notFound)
	}
	if a.State != updates.StateReady {
		return &updatesv1.ApplyUpdateResponse{Decision: updatesv1.Decision(updates.DecisionAlreadyAccepted), State: updatesv1.UpdateState(a.State)}, nil
	}
	d.set(a, updates.StateSwitching, 0)
	d.restart <- struct{}{}
	return &updatesv1.ApplyUpdateResponse{Decision: updatesv1.Decision(updates.DecisionAccepted), State: updatesv1.UpdateState(updates.StateReady)}, nil
}

// finish ends a trial.
func (d *Device) finish(id int32, s updates.State, why updates.Reason) (updatesv1.UpdateState, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	a := d.find(id)
	if a == nil {
		return 0, status(notFound)
	}
	if a.State != updates.StateTrial && a.State != s {
		return 0, status(link.CodeFailedPrecondition)
	}
	if a.State == updates.StateTrial {
		d.set(a, s, why)
		if s == updates.StateRolledBack {
			d.Running = a.From
			d.restart <- struct{}{}
		}
	}
	return updatesv1.UpdateState(a.State), nil
}

func (d *Device) cancel(_ context.Context, q *updatesv1.CancelUpdateRequest) (*updatesv1.CancelUpdateResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	a := d.find(q.GetAttemptId())
	if a == nil {
		return nil, status(notFound)
	}
	if !a.State.Ended() {
		d.set(a, updates.StateFailed, updates.ReasonCancelled)
	}
	return &updatesv1.CancelUpdateResponse{State: updatesv1.UpdateState(a.State)}, nil
}

func (d *Device) history(ctx context.Context, q *updatesv1.ReplayUpdateAttemptsRequest, out *link.Sender[*updatesv1.ReplayUpdateAttemptsResponse]) error {
	d.mu.Lock()
	var past []*updatesv1.AttemptStatus
	for i := len(d.log) - 1; i >= 0 && len(past) < int(q.GetMaxCount()); i-- {
		past = append(past, wire(d.log[i]))
	}
	d.mu.Unlock()
	for _, a := range past {
		if err := out.Send(ctx, &updatesv1.ReplayUpdateAttemptsResponse{Attempt: a}); err != nil {
			return err
		}
	}
	return nil
}
