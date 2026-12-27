package host

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	thermov1 "example.test/gen/acme/thermo/v1"
	"github.com/the-protobuf-project/runtime-go/link"
)

const (
	slowConsumer     = 150 * time.Millisecond // the consumer of the first replay: slower than the device sends
	stuckConsumer    = 500 * time.Millisecond // so slow that the replay cannot end before its deadline
	shortDeadline    = 1500 * time.Millisecond
	readingsBefore   = 15 // readings that the device must have kept before the first replay
	statusCancelled  = 1
	statusInvalidArg = 3
	statusDeadline   = 4
)

// problem is a failed check: what was seen, and the error of the link when there was one.
func problem(seen string, err error) error {
	if err != nil {
		return fmt.Errorf("%s: %w", seen, err)
	}
	return errors.New(seen)
}

// replayed is what a ReplayReadings call gave: the items taken, the values of the
// first and of the last, whether each was the next one of the ramp with a later
// uptime, and the final status of the call.
type replayed struct {
	items       int
	first, last int32
	ordered     bool
	status      link.Code
	uptime      time.Duration
}

// take records one item.
func (r *replayed) take(m *thermov1.ReplayReadingsResponse) {
	v, up := m.GetReading().GetCentiCelsius(), m.GetReading().GetUptime().AsDuration()
	if r.items == 0 {
		r.first, r.ordered = v, true
	} else if v != next(r.last) || up <= r.uptime {
		r.ordered = false
	}
	r.last, r.uptime = v, up
	r.items++
}

// replayWith asks ReplayReadings for count readings with ctx as the context of the
// call, and takes the items one every pace (at once when pace is 0) until the call ends.
func (h *Host) replayWith(ctx context.Context, count int32, pace time.Duration) (replayed, error) {
	res := replayed{ordered: true}
	st, err := h.svc.ReplayReadings.Call(ctx, &thermov1.ReplayReadingsRequest{Count: count})
	if err != nil {
		return res, err
	}
	defer func() { _ = st.Close() }()
	for {
		m, err := st.Recv(h.ctx)
		if errors.Is(err, io.EOF) {
			return res, nil
		}
		if err != nil {
			res.status, err = status(err)
			return res, err
		}
		if ctx.Err() == nil { // after the deadline only the end of the call is read: the items that were already queued are not taken
			res.take(m)
		}
		select {
		case <-time.After(pace):
		case <-ctx.Done():
		}
	}
}

// replay takes the last ten readings with a consumer slower than the device, so
// that the device waits for credit.
func (h *Host) replay() error {
	ctx, stop := h.within()
	defer stop()
	if err := h.rd.waitCount(ctx, readingsBefore); err != nil {
		return fmt.Errorf("the device has no %d readings", readingsBefore)
	}
	newest, _ := h.rd.value(h.rd.count() - 1)
	r, err := h.replayWith(ctx, 10, slowConsumer)
	if err != nil || r.status != 0 || r.items != 10 || !r.ordered {
		return problem(fmt.Sprintf("replay of 10: status %d, %d items, in order %t", r.status, r.items, r.ordered), err)
	}
	if r.last < newest || r.last > newest+3 || r.last-r.first != 9 {
		return fmt.Errorf("replay of 10: %d to %d, the last reading was %d", r.first, r.last, newest)
	}
	h.say("ReplayReadings: 10 items in order, %d to %d, consumer slower than the device (%d ms an item), status 0",
		r.first, r.last, slowConsumer.Milliseconds())
	return nil
}

// refused asks for counts outside 1..60: INVALID_ARGUMENT and no item.
func (h *Host) refused() error {
	for _, count := range []int32{61, 0} {
		ctx, stop := h.within()
		r, err := h.replayWith(ctx, count, 0)
		stop()
		if err != nil || r.status != statusInvalidArg || r.items != 0 {
			return problem(fmt.Sprintf("replay of %d: status %d, %d items", count, r.status, r.items), err)
		}
		h.say("ReplayReadings: count %d refused, status %d (INVALID_ARGUMENT), 0 items", count, r.status)
	}
	return nil
}

// after checks that a replay of n readings works: the device freed its state.
func (h *Host) after(n int32, what string) error {
	ctx, stop := h.within()
	defer stop()
	r, err := h.replayWith(ctx, n, 0)
	if err != nil || r.status != 0 || r.items != int(n) || !r.ordered {
		return problem(fmt.Sprintf("replay after the %s: status %d, %d items", what, r.status, r.items), err)
	}
	h.say("ReplayReadings: after the %s, %d items in order, %d to %d, status 0", what, n, r.first, r.last)
	return nil
}

// cancel cancels a replay after the device offered an item, then replays again.
func (h *Host) cancel() error {
	ctx, stop := h.within()
	defer stop()
	st, err := h.svc.ReplayReadings.Call(ctx, &thermov1.ReplayReadingsRequest{Count: 60})
	if err != nil {
		return err
	}
	if _, err := st.Recv(ctx); err != nil {
		return fmt.Errorf("the replay was not offered an item: %w", err)
	}
	_ = st.Close()
	_, end := st.Recv(ctx)
	if code, err := status(end); err != nil || code != statusCancelled {
		return problem(fmt.Sprintf("cancelled replay: status %d", code), err)
	}
	h.say("ReplayReadings: cancelled after the device offered an item, status %d (CANCELLED)", statusCancelled)
	return h.after(5, "cancel")
}

// deadline replays with a consumer too slow to end in the deadline that the host
// gives the call (not the 10 s of the method), then replays again.
func (h *Host) deadline() error {
	ctx, stop := context.WithTimeout(h.ctx, shortDeadline)
	defer stop()
	start := time.Now()
	r, err := h.replayWith(ctx, 60, stuckConsumer)
	took := time.Since(start)
	if err != nil || r.status != statusDeadline || took < shortDeadline-100*time.Millisecond || took > shortDeadline+time.Second {
		return problem(fmt.Sprintf("deadline replay: status %d after %s", r.status, took), err)
	}
	h.say("ReplayReadings: deadline passed after %d ms, status %d (DEADLINE_EXCEEDED), %d items taken",
		took.Milliseconds(), r.status, r.items)
	return h.after(3, "deadline")
}
