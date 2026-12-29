package updates

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/the-protobuf-project/runtime-go/link"
	updatesv1 "github.com/the-protobuf-project/runtime-go/updates/gen/tpp/updates/v1"
)

// The calls of the service, one method each. [Host.Run] makes them in the right
// order and repeats what a lost reply leaves open; these are for a tool that does one step. An
// error is that of the link: a [link.StatusError] holds the status of the device.

// Status reads the facts of the device and an attempt: the latest for id 0.
func (h *Host) Status(ctx context.Context, id uint32) (Status, error) {
	r, err := link.Call[*updatesv1.InspectUpdateStatusRequest, *updatesv1.InspectUpdateStatusResponse](ctx, h.l, h.table.Inspect,
		&updatesv1.InspectUpdateStatusRequest{AttemptId: int32(id)})
	if err != nil {
		return Status{}, err
	}
	return Status{Device: deviceOf(r.GetDevice()), Attempt: attemptOf(r.GetAttempt())}, nil
}

// Offer hands the manifest of rel to the device as attempt id. chunk is a wish
// for the chunk size, 0 for none. A refusal is a Reply and not an error.
func (h *Host) Offer(ctx context.Context, rel *Release, id uint32, chunk int) (Reply, error) {
	if id == 0 || rel == nil {
		return Reply{}, link.ErrInvalidArgument
	}
	r, err := link.Call[*updatesv1.OfferUpdateRequest, *updatesv1.OfferUpdateResponse](ctx, h.l, h.table.Offer, &updatesv1.OfferUpdateRequest{
		AttemptId: int32(id), PreferredChunk: int32(chunk),
		Manifest: &updatesv1.SignedManifest{Body: rel.signed.Body, KeyId: int64(rel.signed.KeyID), Signature: rel.signed.Signature},
	})
	if err != nil {
		return Reply{}, err
	}
	return Reply{
		Decision: Decision(r.GetDecision()), Reason: Reason(r.GetReason()), State: State(r.GetState()), Offset: r.GetOffset(), ChunkSize: int(r.GetChunkSize()),
		Current: uint32(r.GetCurrentAttemptId()), Retry: r.GetRetryDelay().AsDuration(),
	}, nil
}

// Apply asks the device to restart into the image of a ready attempt, delay
// after it marked the slot (0: the device's own, one second). Accepted does not
// mean that it restarted: the state says so.
func (h *Host) Apply(ctx context.Context, id uint32, delay time.Duration) (Reply, error) {
	q := &updatesv1.ApplyUpdateRequest{AttemptId: int32(id)}
	if delay > 0 {
		q.RebootDelay = durationpb.New(delay)
	}
	r, err := link.Call[*updatesv1.ApplyUpdateRequest, *updatesv1.ApplyUpdateResponse](ctx, h.l, h.table.Apply, q)
	if err != nil {
		return Reply{}, err
	}
	return Reply{Decision: Decision(r.GetDecision()), Reason: Reason(r.GetReason()), State: State(r.GetState())}, nil
}

// Confirm keeps the image that is on trial. The state is still StateTrial while
// the device waits for its own health check.
func (h *Host) Confirm(ctx context.Context, id uint32) (State, error) {
	r, err := link.Call[*updatesv1.ConfirmUpdateRequest, *updatesv1.ConfirmUpdateResponse](ctx, h.l, h.table.Confirm, &updatesv1.ConfirmUpdateRequest{AttemptId: int32(id)})
	return State(r.GetState()), err
}

// Revert ends a trial: the device restarts into the old image.
func (h *Host) Revert(ctx context.Context, id uint32) (State, error) {
	r, err := link.Call[*updatesv1.RevertUpdateRequest, *updatesv1.RevertUpdateResponse](ctx, h.l, h.table.Revert, &updatesv1.RevertUpdateRequest{AttemptId: int32(id)})
	return State(r.GetState()), err
}

// Cancel ends an attempt before the restart. An attempt that ended before keeps its state.
func (h *Host) Cancel(ctx context.Context, id uint32) (State, error) {
	r, err := link.Call[*updatesv1.CancelUpdateRequest, *updatesv1.CancelUpdateResponse](ctx, h.l, h.table.Cancel, &updatesv1.CancelUpdateRequest{AttemptId: int32(id)})
	return State(r.GetState()), err
}

// History reads up to n attempts from the device, 1 to 32, the newest first.
func (h *Host) History(ctx context.Context, n int) ([]AttemptStatus, error) {
	s, err := link.CallServerStream[*updatesv1.ReplayUpdateAttemptsRequest, *updatesv1.ReplayUpdateAttemptsResponse](ctx, h.l, h.table.History,
		&updatesv1.ReplayUpdateAttemptsRequest{MaxCount: int32(n)})
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.Close() }()
	var out []AttemptStatus
	for {
		r, err := s.Recv(ctx)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return out, fmt.Errorf("updates: history: %w", err)
		}
		out = append(out, attemptOf(r.GetAttempt()))
	}
}

// Notice is what a device says by itself while an attempt goes on. A lost one
// costs nothing: Status has the truth.
type Notice struct {
	ID           uint32
	State        State
	Reason       Reason
	Offset, Size int64 // 0 for a change of state
}

// Notices returns what the device says about its attempts, until ctx ends: about
// one message a second of an upload, and one for each change of state.
func (h *Host) Notices(ctx context.Context) (<-chan Notice, error) {
	progress, err := link.Subscribe[*updatesv1.PublishUpdateProgressRequest](ctx, h.l, h.table.Progress)
	if err != nil {
		return nil, err
	}
	events, err := link.Subscribe[*updatesv1.PublishUpdateEventRequest](ctx, h.l, h.table.Event)
	if err != nil {
		return nil, err
	}
	out := make(chan Notice)
	go func() {
		defer close(out)
		for progress != nil || events != nil {
			var n Notice
			select {
			case p, ok := <-progress:
				if !ok {
					progress = nil
					continue
				}
				n = Notice{ID: uint32(p.GetAttemptId()), State: State(p.GetState()), Offset: p.GetOffset(), Size: p.GetSize()}
			case e, ok := <-events:
				if !ok {
					events = nil
					continue
				}
				n = Notice{ID: uint32(e.GetAttemptId()), State: State(e.GetState()), Reason: Reason(e.GetReason())}
			}
			select {
			case out <- n:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}
