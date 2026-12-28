package runner

import (
	"context"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/stats"
)

// streamCalls and streamRuns are the numbers of benchmarks-transports.md, section 5: 20 stream
// calls in a run, 7 runs.
const (
	streamCalls = 20
	streamRuns  = 7
)

// invalid marks the entry invalid with the first reason it was given.
func invalid(e *report.Entry, format string, a ...any) {
	if e.Valid {
		why := fmt.Sprintf(format, a...)
		e.Valid, e.InvalidReason = false, &why
	}
}

// Execute measures one cell and returns its entry. An entry that could not be measured is kept with valid
// false and the reason (benchmarks-run.md, section 4); Execute never panics for a failed call.
func Execute(ctx context.Context, c Cell, o Options) report.Entry {
	e := c.Entry
	e.Valid, e.Warm, e.AllocMethod = true, true, "runtime.MemStats (both ends when one process has both)"
	e.Notes = append([]string(nil), c.Notes...)
	streams := c.ItemsPerOp > 0
	warmN, window, pilotN := 2000, 1000, pilotCalls
	if streams {
		warmN, window, pilotN = streamCalls, 10, 5
	}
	if o.Warmup > 0 {
		warmN = o.Warmup
	}
	s, err := c.Open(ctx)
	if err != nil {
		invalid(&e, "open: %v", err)
		return e
	}
	warm, err := warmup(ctx, s, warmN, window, e.InFlight)
	if err == nil {
		e.PilotP50, err = pilot(ctx, s, pilotN, e.InFlight)
	}
	s.Close()
	if err != nil {
		invalid(&e, "%v", err)
		return e
	}
	if !warm {
		e.Warm = false
		invalid(&e, "not warm: two windows of %d calls never had p50 within 10 %% of each other", window)
	}
	calls, runs := Plan(e.PilotP50)
	if streams {
		calls, runs = streamCalls, streamRuns
	}
	if o.Calls > 0 {
		calls = o.Calls
	}
	if o.Runs > 0 {
		runs = o.Runs
	}
	e.CallsPerRun, e.WarmupCalls = calls, max(warmN, calls/5)
	if o.Start != nil {
		o.Start()
	}
	acc := &accum{}
	err = acc.runs(ctx, &c, &e, o, calls, runs)
	if err == nil && stats.SpreadPct(stats.Summarize(column(acc.rs, func(r perRun) float64 { return r.p50 }))) > 10 && o.Runs == 0 {
		e.Notes = append(e.Notes, "noisy: spread of p50 above 10 %, the cell was run once more and all runs are in the statistics")
		err = acc.runs(ctx, &c, &e, o, calls, runs)
	}
	if o.End != nil {
		o.End()
	}
	if err != nil {
		invalid(&e, "%v", err)
	}
	if len(acc.rs) == 0 {
		return e
	}
	acc.finish(&c, &e, o, calls)
	return e
}
