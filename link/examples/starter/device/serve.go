package device

import (
	"context"
	"errors"
	"fmt"

	thermov1 "example.test/gen/acme/thermo/v1"
	"github.com/the-protobuf-project/runtime-go/link"
	"google.golang.org/protobuf/types/known/durationpb"
)

// refuse is the answer to a request that the proto does not allow.
func refuse() error { return &link.StatusError{Code: link.CodeInvalidArgument, Op: "serve"} }

// configure serves ConfigureReporting: an interval below 100 ms is made 100 ms
// (the answer says so); none, or above 60 s, is INVALID_ARGUMENT.
func (d *Device) configure(_ context.Context, q *thermov1.ConfigureReportingRequest) (*thermov1.ConfigureReportingResponse, error) {
	if q.GetInterval() == nil || q.GetInterval().AsDuration() > maxInterval {
		d.say(fmt.Sprintf("%s.ConfigureReporting served: %d ms asked (refused)", service, q.GetInterval().AsDuration().Milliseconds()))
		return nil, refuse()
	}
	ask := q.GetInterval().AsDuration()
	now := max(ask, minInterval)
	d.mu.Lock()
	d.interval = now
	d.mu.Unlock()
	select {
	case d.changed <- struct{}{}:
	default:
	}
	d.say(fmt.Sprintf("%s.ConfigureReporting served: %d ms asked, now %d ms", service, ask.Milliseconds(), now.Milliseconds()))
	return &thermov1.ConfigureReportingResponse{Interval: durationpb.New(now)}, nil
}

// last returns copies of the last n readings, oldest first.
func (d *Device) last(n int) []*thermov1.Reading {
	d.mu.Lock()
	defer d.mu.Unlock()
	from := max(len(d.ring)-n, 0)
	return append([]*thermov1.Reading(nil), d.ring[from:]...)
}

// replay serves ReplayReadings: the last count readings, oldest first, one message
// each, taken when the call starts, so the ring may go on while a slow host takes
// its time. The call ends OK after the last item; a cancel or a deadline ends it early.
func (d *Device) replay(ctx context.Context, q *thermov1.ReplayReadingsRequest, out *link.Sender[*thermov1.ReplayReadingsResponse]) error {
	if q.GetCount() < 1 || q.GetCount() > ringSize {
		d.say(fmt.Sprintf("%s.ReplayReadings served: %d (refused)", service, q.GetCount()))
		return refuse()
	}
	items := d.last(int(q.GetCount()))
	d.say(fmt.Sprintf("%s.ReplayReadings served: %d asked, %d in the ring", service, q.GetCount(), len(items)))
	for _, r := range items {
		if err := out.Send(ctx, &thermov1.ReplayReadingsResponse{Reading: r}); err != nil {
			d.say(fmt.Sprintf("%s.ReplayReadings ended: %s", service, ended(ctx)))
			return err
		}
	}
	d.say(fmt.Sprintf("%s.ReplayReadings finished: %d readings sent", service, len(items)))
	return nil
}

// ended says how a replay that did not finish ended.
func ended(ctx context.Context) string {
	if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return "status 4 (deadline exceeded)"
	}
	return "status 1 (cancelled)"
}
