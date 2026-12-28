package runner

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
)

func TestPlanFollowsTheTableOfSection5(t *testing.T) {
	for _, c := range []struct {
		p          float64
		calls, run int
	}{{50, 10000, 7}, {5000, 10000, 7}, {5001, 1000, 7}, {100000, 1000, 7}, {100001, 1000, 3}} {
		if calls, runs := Plan(c.p); calls != c.calls || runs != c.run {
			t.Errorf("Plan(%v) = %d calls, %d runs; want %d, %d", c.p, calls, runs, c.calls, c.run)
		}
	}
}

// fake returns a cell whose operation takes about 20 microseconds; snap is the count of the session.
func fake(op Op, snap func() Snapshot) Cell {
	return Cell{
		Entry: report.Entry{Case: "echo.8", Layer: "gen", Transport: "memory", Label: "host", Role: "both", InFlight: 1, Variant: "plain"},
		Open: func(context.Context) (*Session, error) {
			return &Session{Op: op, Snap: snap, Close: func() {}}, nil
		},
		BytesPerOp: 16,
	}
}

func spin(d time.Duration) {
	for end := time.Now().Add(d); time.Now().Before(end); {
	}
}

func TestExecuteGivesAValidEntryWithAllNumbers(t *testing.T) {
	var started, ended int
	op := func(context.Context) (time.Duration, error) { spin(20 * time.Microsecond); return 0, nil }
	var e report.Entry
	for try := 0; try < 3; try++ { // a busy machine can fail the warm check; that is its job
		e = Execute(context.Background(), fake(op, func() Snapshot { return Snapshot{} }),
			Options{Calls: 300, Runs: 3, Warmup: 300, Start: func() { started++ }, End: func() { ended++ }})
		if e.Valid || !strings.HasPrefix(*e.InvalidReason, "not warm") {
			break
		}
	}
	if !e.Valid {
		t.Fatalf("the entry is invalid: %v", *e.InvalidReason)
	}
	if e.Runs != 3 || e.CallsPerRun != 300 || e.CallsTotal != 900 || e.WarmupCalls != 300 {
		t.Errorf("runs %d, calls per run %d, total %d, warm-up %d", e.Runs, e.CallsPerRun, e.CallsTotal, e.WarmupCalls)
	}
	if e.P50 == nil || e.P99 == nil || e.Max == nil || e.P90 == nil {
		t.Fatal("a p50 needs its p90, p99 and max")
	}
	if e.P50.Median < 20 || e.P50.Median > e.P99.Median || e.P99.Median > e.Max.Median {
		t.Errorf("p50 %v, p99 %v, max %v: the order is wrong or p50 is below the 20 us of the operation", e.P50.Median, e.P99.Median, e.Max.Median)
	}
	if e.CallsPerS == nil || e.BytesPerS == nil || e.ItemsPerS != nil || e.FirstItem != nil || e.TxBytes != nil || e.TxUnits != nil {
		t.Error("a call has rates, and no items, no first item and, with no count, no wire bytes (null, not 0)")
	}
	if started != 1 || ended != 1 {
		t.Errorf("START and END are written once around the measured phase: %d and %d", started, ended)
	}
	if e.Allocs == nil || e.Worst == nil || e.SpreadPct == nil {
		t.Error("allocations, the worst call and the spread are part of every entry")
	}
}

func TestExecuteAtEightInFlightSeesEight(t *testing.T) {
	op := func(context.Context) (time.Duration, error) { time.Sleep(200 * time.Microsecond); return 0, nil }
	c := fake(op, func() Snapshot { return Snapshot{} })
	c.Entry.InFlight = 8
	e := Execute(context.Background(), c, Options{Calls: 400, Runs: 2, Warmup: 100})
	if e.InFlightSeen != 8 {
		t.Errorf("in_flight_max_seen = %d, want 8 for calls of 200 us on 8 workers", e.InFlightSeen)
	}
}

func TestAFailedCallMakesTheEntryInvalidWithItsReason(t *testing.T) {
	var opens atomic.Int64
	op := func(context.Context) (time.Duration, error) {
		if opens.Load() >= 2 { // the first session is the warm-up, the second a run
			return 0, errors.New("the reply was wrong")
		}
		return 0, nil
	}
	c := fake(op, func() Snapshot { return Snapshot{} })
	open := c.Open
	c.Open = func(ctx context.Context) (*Session, error) { opens.Add(1); return open(ctx) }
	e := Execute(context.Background(), c, Options{Calls: 200, Runs: 2, Warmup: 200})
	if e.Valid || e.InvalidReason == nil || !strings.Contains(*e.InvalidReason, "the reply was wrong") {
		t.Fatalf("valid %v, reason %v", e.Valid, e.InvalidReason)
	}
}

func TestRetransmitsOnACleanTransportMakeTheEntryInvalid(t *testing.T) {
	var calls atomic.Int64
	op := func(context.Context) (time.Duration, error) { calls.Add(1); return 0, nil }
	snap := func() Snapshot { return Snapshot{Retransmits: calls.Load() / 100, SessionsLost: 0} }
	e := Execute(context.Background(), fake(op, snap), Options{Calls: 300, Runs: 2, Warmup: 100})
	if e.Valid || !strings.Contains(*e.InvalidReason, "retransmits") {
		t.Fatalf("valid %v, reason %v", e.Valid, e.InvalidReason)
	}
	if e.Counters.Retransmits == 0 || e.P50 == nil {
		t.Error("an invalid entry is kept with its numbers and its counters")
	}
}

func TestStreamCellsUseTwentyCallsAndHaveItemRates(t *testing.T) {
	op := func(context.Context) (time.Duration, error) {
		spin(50 * time.Microsecond)
		return 10 * time.Microsecond, nil
	}
	c := fake(op, func() Snapshot { return Snapshot{TxBytes: 5, TxUnits: 2, TxKnown: true, UnitsKnown: true} })
	c.ItemsPerOp, c.BytesPerOp = 1000, 8000
	e := Execute(context.Background(), c, Options{Runs: 2, Warmup: 20})
	if e.CallsPerRun != 20 || e.ItemsPerS == nil || e.FirstItem == nil || e.FirstItem.Median != 10 {
		t.Fatalf("calls per run %d, items %v, first item %v", e.CallsPerRun, e.ItemsPerS, e.FirstItem)
	}
	if e.TxBytes == nil || e.TxUnits == nil {
		t.Error("a counted transport gives bytes and units")
	}
}

func TestSlowCallsAreListedWithTheirNumber(t *testing.T) {
	var n atomic.Int64
	op := func(context.Context) (time.Duration, error) {
		if n.Add(1)%100 == 0 {
			time.Sleep(120 * time.Millisecond)
		}
		return 0, nil
	}
	e := Execute(context.Background(), fake(op, func() Snapshot { return Snapshot{} }), Options{Calls: 200, Runs: 1, Warmup: 50, Slow: true})
	if e.Over100ms == nil || *e.Over100ms == 0 || len(e.SlowCalls) == 0 || e.SlowCalls[0].TookMS < 100 || len(e.Histogram) == 0 {
		t.Fatalf("over %v, slow %v, histogram %v", e.Over100ms, e.SlowCalls, e.Histogram)
	}
}
