package runner

import (
	"runtime"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/stats"
)

// perRun are the numbers taken from one run; the entry holds their medians, minimums and maximums.
type perRun struct {
	p50, p90, p99, max, callsPerS, bytesPerS, itemsPerS, first float64
}

// measure takes the numbers of one run from its phase.
func measure(c *Cell, p phase) perRun {
	sorted := stats.Sorted(micros(p.durs))
	secs := p.wall.Seconds()
	n := float64(len(p.durs))
	r := perRun{p50: stats.Percentile(sorted, 0.50), p90: stats.Percentile(sorted, 0.90), p99: stats.Percentile(sorted, 0.99),
		max: sorted[len(sorted)-1], callsPerS: n / secs, bytesPerS: n * float64(c.BytesPerOp) / secs}
	if c.ItemsPerOp > 0 {
		r.itemsPerS = n * float64(c.ItemsPerOp) / secs
		r.first = stats.Percentile(stats.Sorted(micros(p.firsts)), 0.5)
	}
	return r
}

// column returns one number of every run as a slice.
func column(rs []perRun, f func(perRun) float64) []float64 {
	out := make([]float64, len(rs))
	for i, r := range rs {
		out[i] = f(r)
	}
	return out
}

// fill writes the statistics over the runs into the entry.
func fill(e *report.Entry, c *Cell, rs []perRun) {
	e.P50 = stats.Summarize(column(rs, func(r perRun) float64 { return r.p50 }))
	e.P90 = stats.Summarize(column(rs, func(r perRun) float64 { return r.p90 }))
	e.P99 = stats.Summarize(column(rs, func(r perRun) float64 { return r.p99 }))
	e.Max = stats.Summarize(column(rs, func(r perRun) float64 { return r.max }))
	e.CallsPerS = stats.Summarize(column(rs, func(r perRun) float64 { return r.callsPerS }))
	e.BytesPerS = stats.Summarize(column(rs, func(r perRun) float64 { return r.bytesPerS }))
	if c.ItemsPerOp > 0 {
		e.ItemsPerS = stats.Summarize(column(rs, func(r perRun) float64 { return r.itemsPerS }))
		e.FirstItem = stats.Summarize(column(rs, func(r perRun) float64 { return r.first }))
	}
	w := e.Max.Max
	e.Worst = &w
	sp := stats.SpreadPct(e.P50)
	e.SpreadPct = &sp
	e.Noisy = sp > 10
}

// memNow reads the allocation counters of the process; it is never called inside a measured phase.
func memNow() (mallocs, bytes uint64) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.Mallocs, m.TotalAlloc
}

// slowCalls returns the calls of a phase above 100 ms, numbered from base, and how many there were.
func slowCalls(p phase, base int) (list []report.SlowCall, count int) {
	for i, d := range p.durs {
		if d > 100*time.Millisecond {
			count++
			list = append(list, report.SlowCall{N: base + i, AtMS: float64(p.starts[i].Microseconds()) / 1000, TookMS: float64(d.Microseconds()) / 1000})
		}
	}
	return list, count
}
