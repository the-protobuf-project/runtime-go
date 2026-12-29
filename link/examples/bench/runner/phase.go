package runner

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/clock"
)

// phase is what one stretch of calls left behind.
type phase struct {
	durs    []time.Duration // by call number
	starts  []time.Duration // from the start of the phase, by call number
	firsts  []time.Duration
	wall    time.Duration
	maxSeen int
	err     error
}

// runPhase makes calls operations with inFlight of them open at a time: the next starts when one ends
// (a closed loop). The first error stops the phase and is kept.
func runPhase(ctx context.Context, op Op, calls, inFlight int) phase {
	p := phase{durs: make([]time.Duration, calls), starts: make([]time.Duration, calls), firsts: make([]time.Duration, calls)}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var next, open, seen atomic.Int64
	var once sync.Once
	var wg sync.WaitGroup
	base := clock.Now()
	for w := 0; w < inFlight; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= calls || ctx.Err() != nil {
					return
				}
				n := open.Add(1)
				for m := seen.Load(); n > m && !seen.CompareAndSwap(m, n); m = seen.Load() {
				}
				t0 := clock.Now()
				first, err := op(ctx)
				d := t0.Since()
				open.Add(-1)
				p.durs[i], p.starts[i], p.firsts[i] = d, t0.Sub(base), first
				if err != nil {
					once.Do(func() { p.err = err; cancel() })
					return
				}
			}
		}()
	}
	wg.Wait()
	p.wall = base.Since()
	p.maxSeen = int(seen.Load())
	return p
}

// micros returns the durations in microseconds as floating point numbers.
func micros(d []time.Duration) []float64 {
	out := make([]float64, len(d))
	for i, v := range d {
		out[i] = float64(v.Nanoseconds()) / 1000
	}
	return out
}
