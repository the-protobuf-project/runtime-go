package host

import (
	"context"
	"fmt"
	"io"
	"time"

	thermov1 "example.test/gen/acme/thermo/v1"
	"github.com/the-protobuf-project/runtime-go/link"
	thermo "github.com/the-protobuf-project/runtime-go/link/examples/starter/generated/host/acme/thermo/v1/link"
	"google.golang.org/protobuf/types/known/durationpb"
)

// boundsSteps is the number of steps of [Bounds].
const boundsSteps = 12

// Bounds runs the case bounds over l, which must have been made with [Config]: the
// twelve steps of the table of the starter README, the limits of the contract of the
// Thermometer (an interval of 100 ms to 60 s, a count of 1 to 60) and the values just
// outside them. It writes "host: bounds N: ok" after each step and "host: bounds
// passed" at the end, and returns nil, or an error that names the step, after the
// line "host: FAILED in bounds step N: ...". It does not close l.
func Bounds(ctx context.Context, l link.Link, out io.Writer) error {
	h := &Host{ctx: ctx, l: l, svc: thermo.UseThermometer(l), out: out, rd: newReadings()}
	sctx, stop := context.WithCancel(ctx)
	defer stop()
	sub, err := h.svc.PublishReading.Subscribe(sctx)
	if err != nil {
		return err
	}
	go h.rd.collect(sub)
	h.say(TableLine())
	if err := h.open(); err != nil { // the session first, as the first phase of Run does
		h.say("FAILED before bounds step 1: %v", err)
		return fmt.Errorf("bounds: %w", err)
	}
	b := &boundsRun{Host: h}
	steps := [boundsSteps]func() error{b.accepted(1000), b.accepted(60000), b.after3, b.refusedAt(99), b.refusedAt(60001),
		b.refusedEmpty, b.stillFast, b.ringFull, b.replayOne, b.replayAll, b.replayRefused, b.replayAfter}
	for i, step := range steps {
		if err := step(); err != nil {
			h.say("FAILED in bounds step %d: %v", i+1, err)
			return fmt.Errorf("bounds step %d: %w", i+1, err)
		}
		h.say("bounds %d: ok", i+1)
	}
	h.say("bounds passed")
	return nil
}

// boundsRun is a run of the steps: what step 3 left for the steps after it.
type boundsRun struct {
	*Host
	atStep3 int // readings taken when step 3 ended
}

// want checks the answer of one ConfigureReporting of the interval ms: status and, when it is OK, the interval of the response.
func (b *boundsRun) want(ms int64, ok bool) error {
	answered, code, err := b.configureOnce(ms)
	switch {
	case err != nil:
		return err
	case ok && (code != link.CodeOK || answered != ms):
		return fmt.Errorf("%d ms: status %d, answered %d ms", ms, code, answered)
	case !ok && (code != link.CodeInvalidArgument || answered != 0):
		return fmt.Errorf("%d ms: status %d, answered %d ms, want INVALID_ARGUMENT and no response", ms, code, answered)
	}
	return nil
}

// accepted is steps 1 and 2: an interval of the contract is accepted and answered as asked.
func (b *boundsRun) accepted(ms int64) func() error { return func() error { return b.want(ms, true) } }

// after3 is step 3: the lower limit, 100 ms, is accepted.
func (b *boundsRun) after3() error {
	if err := b.want(100, true); err != nil {
		return err
	}
	b.atStep3 = b.rd.count()
	return nil
}

// refusedAt is steps 4 and 5: one millisecond below the lower limit and one above the upper limit.
func (b *boundsRun) refusedAt(ms int64) func() error {
	return func() error { return b.want(ms, false) }
}

// refusedEmpty is step 6: no interval at all, then a negative one.
func (b *boundsRun) refusedEmpty() error {
	ctx, stop := b.within()
	defer stop()
	_, err := b.svc.ConfigureReporting.Call(ctx, &thermov1.ConfigureReportingRequest{})
	if code, err := status(err); err != nil || code != link.CodeInvalidArgument {
		return problem(fmt.Sprintf("no interval: status %d", code), err)
	}
	ctx, stop = b.within()
	defer stop()
	_, err = b.svc.ConfigureReporting.Call(ctx, &thermov1.ConfigureReportingRequest{Interval: durationpb.New(-time.Second)})
	if code, err := status(err); err != nil || code != link.CodeInvalidArgument {
		return problem(fmt.Sprintf("-1 s: status %d", code), err)
	}
	return nil
}

// stillFast is step 7: the refusals changed nothing, so at least three readings come within a second.
func (b *boundsRun) stillFast() error {
	c0 := b.rd.count()
	ctx, stop := context.WithTimeout(b.ctx, time.Second)
	defer stop()
	if err := b.rd.waitCount(ctx, c0+3); err != nil {
		return fmt.Errorf("%d readings in 1 s, the interval in use is not 100 ms", b.rd.count()-c0)
	}
	return nil
}

// ringFull is step 8: sixty readings since step 3, so the ring of the device holds sixty.
func (b *boundsRun) ringFull() error {
	ctx, stop := context.WithTimeout(b.ctx, 10*time.Second)
	defer stop()
	if err := b.rd.waitCount(ctx, b.atStep3+60); err != nil {
		return fmt.Errorf("%d readings since step 3 in 10 s", b.rd.count()-b.atStep3)
	}
	return nil
}

// replayCount asks for count readings and checks the status, the number of items and their order.
func (b *boundsRun) replayCount(count int32, code link.Code, items int) error {
	ctx, stop := b.within()
	defer stop()
	r, err := b.replayWith(ctx, count, 0)
	if err != nil || r.status != code || r.items != items || !r.ordered {
		return problem(fmt.Sprintf("replay of %d: status %d, %d items, in order %t", count, r.status, r.items, r.ordered), err)
	}
	return nil
}

func (b *boundsRun) replayOne() error { return b.replayCount(1, link.CodeOK, 1) }
func (b *boundsRun) replayAll() error { return b.replayCount(60, link.CodeOK, 60) }

// replayRefused is step 11: a count of 0, of -1 and of 61 is INVALID_ARGUMENT and gives no item.
func (b *boundsRun) replayRefused() error {
	for _, count := range []int32{0, -1, 61} {
		if err := b.replayCount(count, link.CodeInvalidArgument, 0); err != nil {
			return err
		}
	}
	return nil
}

// replayAfter is step 12: a refusal left no state behind.
func (b *boundsRun) replayAfter() error { return b.replayCount(10, link.CodeOK, 10) }
