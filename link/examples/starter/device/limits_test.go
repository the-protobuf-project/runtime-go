package device

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	thermov1 "example.test/gen/acme/thermo/v1"
	"github.com/the-protobuf-project/runtime-go/link"
	thermo "github.com/the-protobuf-project/runtime-go/link/examples/starter/generated/host/acme/thermo/v1/link"
	"github.com/the-protobuf-project/runtime-go/link/examples/starter/host"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"google.golang.org/protobuf/types/known/durationpb"
)

// TestTheLimitsOfTheContract: just below, at and just above each limit, on the predicates.
func TestTheLimitsOfTheContract(t *testing.T) {
	for _, c := range []struct {
		d  time.Duration
		ok bool
	}{{-time.Second, false}, {0, false}, {99 * time.Millisecond, false}, {minInterval - 1, false}, {minInterval, true}, {minInterval + 1, true},
		{maxInterval - 1, true}, {maxInterval, true}, {maxInterval + 1, false}, {maxInterval + time.Millisecond, false}} {
		if intervalOK(c.d) != c.ok {
			t.Errorf("interval %v: accepted %t", c.d, !c.ok)
		}
	}
	for n, ok := range map[int32]bool{-1: false, 0: false, 1: true, 2: true, 59: true, 60: true, 61: false} {
		if countOK(n) != ok {
			t.Errorf("count %d: accepted %t", n, !ok)
		}
	}
}

// pair is a device with sixty readings in its ring and a client of the generated host code on the other end.
func pair(t *testing.T) (*Device, *thermo.Thermometer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	w := memory.NewWire()
	t.Cleanup(func() { w.Close() })
	hl, err := memory.Connect(ctx, w.A(), host.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hl.Close() })
	dl, err := memory.Connect(ctx, w.B(), Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dl.Close() })
	d := New(dl, nil)
	for range ringSize {
		d.take()
	}
	stop, err := d.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	if err := hl.WaitOpen(ctx); err != nil {
		t.Fatal(err)
	}
	return d, thermo.UseThermometer(hl)
}

// code is the status that err carries, 0 for nil.
func code(t *testing.T, err error) link.Code {
	t.Helper()
	var se *link.StatusError
	switch {
	case err == nil:
		return link.CodeOK
	case errors.As(err, &se):
		return se.Code
	}
	t.Fatalf("not a status: %v", err)
	return 0
}

// A value outside the contract is refused with INVALID_ARGUMENT, with no response, and the interval in use stays; the
// limits are accepted and answered to the nanosecond.
func TestConfigureReportingRefusesAndChangesNothing(t *testing.T) {
	d, svc := pair(t)
	ctx := context.Background()
	for _, c := range []struct {
		ask  *durationpb.Duration
		want time.Duration // 0: refused
	}{
		{durationpb.New(99 * time.Millisecond), 0}, {durationpb.New(minInterval - 1), 0}, {durationpb.New(0), 0}, {durationpb.New(-time.Second), 0},
		{nil, 0}, {durationpb.New(maxInterval + 1), 0}, {durationpb.New(maxInterval + time.Millisecond), 0},
		{durationpb.New(minInterval), minInterval}, {durationpb.New(minInterval + 1), minInterval + 1},
		{durationpb.New(maxInterval - 1), maxInterval - 1}, {durationpb.New(maxInterval), maxInterval},
	} {
		before := d.current()
		r, err := svc.ConfigureReporting.Call(ctx, &thermov1.ConfigureReportingRequest{Interval: c.ask})
		if c.want == 0 {
			if code(t, err) != link.CodeInvalidArgument || r != nil || d.current() != before {
				t.Errorf("%v: status %d, response %v, interval %v (was %v)", c.ask.AsDuration(), code(t, err), r, d.current(), before)
			}
			continue
		}
		if err != nil || r.GetInterval().AsDuration() != c.want || d.current() != c.want {
			t.Errorf("%v: %v, response %v, interval %v", c.ask.AsDuration(), err, r, d.current())
		}
	}
}

// replay asks for count readings and returns the status and the number of items.
func replay(t *testing.T, svc *thermo.Thermometer, count int32) (link.Code, int) {
	t.Helper()
	ctx := context.Background()
	st, err := svc.ReplayReadings.Call(ctx, &thermov1.ReplayReadingsRequest{Count: count})
	if err != nil {
		return code(t, err), 0
	}
	defer func() { _ = st.Close() }()
	items := 0
	for {
		if _, err := st.Recv(ctx); err != nil {
			if errors.Is(err, io.EOF) {
				return link.CodeOK, items
			}
			return code(t, err), items
		}
		items++
	}
}

// A count of 0, below 0 or above 60 is INVALID_ARGUMENT with no item; 1 and 60 are accepted.
func TestReplayReadingsRefusesAndSendsNothing(t *testing.T) {
	_, svc := pair(t)
	for _, c := range []struct {
		count int32
		code  link.Code
		items int
	}{{-1, link.CodeInvalidArgument, 0}, {0, link.CodeInvalidArgument, 0}, {1, link.CodeOK, 1}, {59, link.CodeOK, 59},
		{60, link.CodeOK, 60}, {61, link.CodeInvalidArgument, 0}, {10, link.CodeOK, 10}} {
		if got, n := replay(t, svc, c.count); got != c.code || n != c.items {
			t.Errorf("count %d: status %d, %d items; want %d, %d", c.count, got, n, c.code, c.items)
		}
	}
}
