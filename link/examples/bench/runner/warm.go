package runner

import (
	"context"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/stats"
)

// pilotCalls is the number of calls of the pilot of benchmarks-transports.md, section 5.
const pilotCalls = 200

// warmup runs the warm-up and the warm check of benchmarks-method.md, section 2, on a session of its
// own: n operations, then windows of w operations until two windows in a row have p50 within 10 %,
// ten more windows at most. It returns whether the cell is warm.
func warmup(ctx context.Context, s *Session, n, w, inFlight int) (bool, error) {
	if p := runPhase(ctx, s.Op, n, inFlight); p.err != nil {
		return false, fmt.Errorf("warm-up: %w", p.err)
	}
	var last float64
	for i := 0; i < 12; i++ {
		p := runPhase(ctx, s.Op, w, inFlight)
		if p.err != nil {
			return false, fmt.Errorf("warm-up window: %w", p.err)
		}
		cur := stats.Median(micros(p.durs))
		if i > 0 && stats.WithinPct(last, cur, 10) {
			return true, nil
		}
		last = cur
	}
	return false, nil
}

// pilot runs the pilot calls after the warm-up and returns their p50 in microseconds.
func pilot(ctx context.Context, s *Session, calls, inFlight int) (float64, error) {
	p := runPhase(ctx, s.Op, calls, inFlight)
	if p.err != nil {
		return 0, fmt.Errorf("pilot: %w", p.err)
	}
	return stats.Percentile(stats.Sorted(micros(p.durs)), 0.5), nil
}

// Plan returns the calls of a run and the number of runs for a pilot p50 in microseconds, by the
// table of benchmarks-transports.md, section 5.
func Plan(pilotP50us float64) (calls, runs int) {
	switch {
	case pilotP50us <= 5000:
		return 10000, 7
	case pilotP50us <= 100000:
		return 1000, 7
	}
	return 1000, 3
}
