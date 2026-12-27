package host

import (
	"fmt"
	"time"

	thermov1 "example.test/gen/acme/thermo/v1"
	"github.com/the-protobuf-project/runtime-go/link"
	table "github.com/the-protobuf-project/runtime-go/link/examples/starter/generated/host/link"
	"google.golang.org/protobuf/types/known/durationpb"
)

// minInterval is the shortest interval that the device makes, the lower bound of the proto.
const minInterval = 100

// open waits for the session and checks what the two sides agreed on.
func (h *Host) open() error {
	ctx, stop := h.within()
	defer stop()
	if err := h.l.WaitOpen(ctx); err != nil {
		return fmt.Errorf("no session within %s: %w", timeout, err)
	}
	info := h.l.Info()
	h.say("session open: names agreed %d, schemas equal %t", info.AgreedNames, info.SchemasEqual)
	if info.AgreedNames != table.NamesCount || !info.SchemasEqual {
		return fmt.Errorf("names agreed %d of %d, schemas equal %t", info.AgreedNames, table.NamesCount, info.SchemasEqual)
	}
	return nil
}

// readings takes three readings of the topic, in the order of the ramp.
func (h *Host) readings() error {
	ctx, stop := h.within()
	defer stop()
	if err := h.rd.waitCount(ctx, 3); err != nil {
		return fmt.Errorf("%d readings in %s", h.rd.count(), timeout)
	}
	if !h.rd.inOrder() {
		return fmt.Errorf("the readings are not in the order of the ramp")
	}
	first, _ := h.rd.value(0)
	last, _ := h.rd.value(2)
	h.say("PublishReading: 3 readings, %d to %d in order", first, last)
	return nil
}

// configureOnce asks ConfigureReporting for ms milliseconds: the interval of the
// answer in ms and the status of the call.
func (h *Host) configureOnce(ms int64) (answered int64, code link.Code, err error) {
	ctx, stop := h.within()
	defer stop()
	q := &thermov1.ConfigureReportingRequest{Interval: durationpb.New(time.Duration(ms) * time.Millisecond)}
	r, err := h.svc.ConfigureReporting.Call(ctx, q)
	if code, err = status(err); err != nil || code != link.CodeOK {
		return 0, code, err
	}
	return r.GetInterval().AsDuration().Milliseconds(), code, nil
}

// configure asks for 100 ms and then checks that the readings arrive that often.
func (h *Host) configure() error {
	answered, code, err := h.configureOnce(minInterval)
	if err != nil || code != link.CodeOK || answered != minInterval {
		return problem(fmt.Sprintf("ConfigureReporting 100 ms: status %d, interval %d ms", code, answered), err)
	}
	h.say("ConfigureReporting: asked 100 ms, answered %d ms, status 0", answered)
	c0 := h.rd.count()
	ctx, stop := h.within()
	defer stop()
	if err := h.rd.waitCount(ctx, c0+6); err != nil {
		return fmt.Errorf("the readings did not speed up")
	}
	// The second reading after the answer and the one four later.
	_, from := h.rd.value(c0 + 1)
	_, to := h.rd.value(c0 + 5)
	gap := to.Sub(from) / 4
	if gap < 50*time.Millisecond || gap > 250*time.Millisecond {
		return fmt.Errorf("readings every %s after asking 100 ms", gap)
	}
	h.say("ConfigureReporting: readings now arrive every %d ms (was 500 ms)", gap.Milliseconds())
	return nil
}

// edges asks for an interval that is too short, which the device makes 100 ms, and
// for one that is too long, which it refuses.
func (h *Host) edges() error {
	for _, ask := range []int64{50, 61000} {
		answered, code, err := h.configureOnce(ask)
		if err != nil {
			return err
		}
		if ask == 50 && (code != link.CodeOK || answered != minInterval) ||
			ask == 61000 && code != link.CodeInvalidArgument {
			return fmt.Errorf("%d ms: status %d, interval %d ms", ask, code, answered)
		}
		h.say("ConfigureReporting: asked %d ms, status %d, answered %d ms", ask, code, answered)
	}
	return nil
}
