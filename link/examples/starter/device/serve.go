package device

import (
	"context"
	"errors"
	"fmt"
	"time"

	thermov1 "example.test/gen/acme/thermo/v1"
	"github.com/the-protobuf-project/runtime-go/link"
	"google.golang.org/protobuf/types/known/durationpb"
)

// refuse is the answer to a request that is outside the contract of the proto:
// the call ends with INVALID_ARGUMENT, and nothing of the device has changed.
func refuse() error { return &link.StatusError{Code: link.CodeInvalidArgument, Op: "serve"} }

// intervalOK says whether d is an interval of the contract: 100 ms to 60 s, the limits included.
func intervalOK(d time.Duration) bool { return d >= minInterval && d <= maxInterval }

// countOK says whether n is a count of the contract: 1 to 60, the limits included.
func countOK(n int32) bool { return n >= 1 && n <= ringSize }

// configure serves ConfigureReporting: an interval from 100 ms to 60 s is the one in
// use from now on, and the answer holds it as asked. A missing interval, one below
// 100 ms (a negative one too) or above 60 s is INVALID_ARGUMENT, with no answer and
// no change: the interval in use stays (decided 2026-12-28).
func (d *Device) configure(_ context.Context, q *thermov1.ConfigureReportingRequest) (*thermov1.ConfigureReportingResponse, error) {
	iv := q.GetInterval()
	if iv == nil || !iv.IsValid() || !intervalOK(iv.AsDuration()) {
		d.say("refused ConfigureReporting")
		return nil, refuse()
	}
	ask := iv.AsDuration()
	d.mu.Lock()
	d.interval = ask
	d.mu.Unlock()
	select {
	case d.changed <- struct{}{}:
	default:
	}
	d.say(fmt.Sprintf("interval %d ms", ask.Milliseconds()))
	return &thermov1.ConfigureReportingResponse{Interval: durationpb.New(ask)}, nil
}

// last returns copies of the last n readings, oldest first.
func (d *Device) last(n int) []*thermov1.Reading {
	d.mu.Lock()
	defer d.mu.Unlock()
	from := max(len(d.ring)-n, 0)
	return append([]*thermov1.Reading(nil), d.ring[from:]...)
}

// replay serves ReplayReadings: the last count readings (all of them when fewer are
// stored), oldest first, one message each, taken when the call starts, so the ring may
// go on while a slow host takes its time. The call ends OK after the last item; a
// cancel or a deadline ends it early. A count below 1 or above 60 is INVALID_ARGUMENT
// and no item is sent.
func (d *Device) replay(ctx context.Context, q *thermov1.ReplayReadingsRequest, out *link.Sender[*thermov1.ReplayReadingsResponse]) error {
	if !countOK(q.GetCount()) {
		d.say("refused ReplayReadings")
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
