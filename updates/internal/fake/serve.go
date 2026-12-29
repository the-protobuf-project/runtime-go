package fake

import (
	"bytes"
	"context"
	"errors"
	"io"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/updates"
	updatesv1 "github.com/the-protobuf-project/runtime-go/updates/gen/tpp/updates/v1"
)

// The statuses that the device answers.
func status(code link.Code) error { return &link.StatusError{Code: code} }

const (
	notFound      link.Code = 5
	alreadyExists link.Code = 6
	outOfRange    link.Code = 11
)

// retry is the pause that a busy device asks for.
const retry = 20_000_000 // ns

func (d *Device) serve(l link.Link) error {
	t := updates.DefaultTable()
	_, e1 := link.Serve(l, t.Inspect, d.inspect)
	_, e2 := link.Serve(l, t.Offer, d.offer)
	_, e3 := link.ServeClientStream(l, t.Upload, d.upload)
	_, e4 := link.Serve(l, t.Apply, d.apply)
	_, e5 := link.Serve(l, t.Confirm, func(_ context.Context, q *updatesv1.ConfirmUpdateRequest) (*updatesv1.ConfirmUpdateResponse, error) {
		s, err := d.finish(q.GetAttemptId(), updates.StateConfirmed, 0)
		return &updatesv1.ConfirmUpdateResponse{State: s}, err
	})
	_, e6 := link.Serve(l, t.Revert, func(_ context.Context, q *updatesv1.RevertUpdateRequest) (*updatesv1.RevertUpdateResponse, error) {
		s, err := d.finish(q.GetAttemptId(), updates.StateRolledBack, updates.ReasonHostRollback)
		return &updatesv1.RevertUpdateResponse{State: s}, err
	})
	_, e7 := link.Serve(l, t.Cancel, d.cancel)
	_, e8 := link.ServeServerStream(l, t.History, d.history)
	return errors.Join(e1, e2, e3, e4, e5, e6, e7, e8)
}

func version(v updates.Version) *updatesv1.Version {
	return &updatesv1.Version{Major: int32(v.Major), Minor: int32(v.Minor), Revision: int32(v.Revision), Build: int64(v.Build)}
}

func wire(a *Attempt) *updatesv1.AttemptStatus {
	if a == nil {
		return &updatesv1.AttemptStatus{State: updatesv1.UpdateState(updates.StateIdle)}
	}
	return &updatesv1.AttemptStatus{AttemptId: int32(a.ID), State: updatesv1.UpdateState(a.State), Reason: updatesv1.UpdateReason(a.Reason), Offset: a.Offset, Size: a.Size,
		PreviousVersion: version(a.From), TargetVersion: version(a.To), ImageDigest: a.ImageDigest[:]}
}

func (d *Device) inspect(context.Context, *updatesv1.InspectUpdateStatusRequest) (*updatesv1.InspectUpdateStatusResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return &updatesv1.InspectUpdateStatusResponse{Device: &updatesv1.DeviceInfo{ProductId: make([]byte, 16), RunningVersion: version(d.Running), MaxChunk: ChunkSize}, Attempt: wire(d.latest())}, nil
}

func (d *Device) offer(_ context.Context, q *updatesv1.OfferUpdateRequest) (*updatesv1.OfferUpdateResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	body := q.GetManifest().GetBody()
	refuse := func(why updates.Reason) (*updatesv1.OfferUpdateResponse, error) {
		return &updatesv1.OfferUpdateResponse{Decision: updatesv1.Decision(updates.DecisionRefused), Reason: updatesv1.UpdateReason(why), RetryDelay: &durationpb.Duration{Nanos: retry}}, nil
	}
	if a := d.find(q.GetAttemptId()); a != nil {
		if !bytes.Equal(a.body, body) {
			return nil, status(alreadyExists)
		}
		return &updatesv1.OfferUpdateResponse{Decision: updatesv1.Decision(updates.DecisionAlreadyAccepted), State: updatesv1.UpdateState(a.State), Offset: a.Offset, ChunkSize: ChunkSize}, nil
	}
	m, err := updates.DecodeManifest(body)
	switch {
	case busy(&d.BusyOffers):
		return refuse(updates.ReasonBusy)
	case err != nil:
		return refuse(updates.ReasonBadManifest)
	case updates.Signed{Body: body, Signature: q.GetManifest().GetSignature()}.Verify(d.Key) != nil:
		return refuse(updates.ReasonBadSignature)
	case m.Version.Compare(d.Running) < 0:
		return refuse(updates.ReasonDowngrade)
	}
	a := &Attempt{body: body, AttemptStatus: updates.AttemptStatus{ID: uint32(q.GetAttemptId()), Size: int64(m.ImageSize), From: d.Running, To: m.Version, ImageDigest: m.ImageDigest}}
	d.log = append(d.log, a)
	d.set(a, updates.StateOffered, 0)
	return &updatesv1.OfferUpdateResponse{Decision: updatesv1.Decision(updates.DecisionAccepted), State: updatesv1.UpdateState(a.State), ChunkSize: ChunkSize}, nil
}

func (d *Device) upload(ctx context.Context, in *link.Receiver[*updatesv1.UploadImageRequest]) (*updatesv1.UploadImageResponse, error) {
	var out updatesv1.UploadImageResponse
	for first := true; ; first = false {
		q, err := in.Recv(ctx)
		if errors.Is(err, io.EOF) {
			return &out, nil
		}
		if err != nil {
			return nil, err
		}
		if done, err := d.chunk(q, first, &out); done || err != nil {
			return &out, err
		}
	}
}

// chunk takes one chunk; done ends the call before the end of the stream.
func (d *Device) chunk(q *updatesv1.UploadImageRequest, first bool, out *updatesv1.UploadImageResponse) (done bool, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	a := d.latest()
	if a == nil || a.ID != uint32(q.GetAttemptId()) {
		return true, status(notFound)
	}
	defer func() {
		out.AttemptId, out.StoredOffset, out.State = q.GetAttemptId(), a.Offset, updatesv1.UpdateState(a.State)
	}()
	if first && busy(&d.BusyUploads) {
		out.Reason, out.RetryDelay = updatesv1.UpdateReason(updates.ReasonBusy), &durationpb.Duration{Nanos: retry}
		return true, nil
	}
	if a.State.Ended() || a.State >= updates.StateVerifying {
		return true, status(link.CodeFailedPrecondition)
	}
	if q.GetOffset() > a.Offset {
		return true, status(outOfRange)
	}
	if d.Deaf || q.GetOffset() < a.Offset {
		return false, nil // a chunk that is here already
	}
	a.slot = append(a.slot, q.GetData()...)
	a.State, a.Offset = updates.StateDownloading, int64(len(a.slot))
	if a.Offset == a.Size {
		d.verify(a)
	}
	return false, nil
}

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
