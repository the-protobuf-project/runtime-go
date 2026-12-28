package runner

import (
	"context"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/stats"
)

// accum collects what the runs of a cell leave behind.
type accum struct {
	rs                  []perRun
	durs                []float64
	enc, dec            []float64
	calls               int64
	counters            report.Counters
	txBytes, txUnits    int64
	txKnown, unitsKnown bool
	mallocs, allocBytes uint64
	slow                []report.SlowCall
	over                int
	maxSeen             int
}

// runs makes n more runs, each in a session of its own, and stops at the first run that fails.
func (a *accum) runs(ctx context.Context, c *Cell, e *report.Entry, o Options, calls, n int) error {
	for i := 0; i < n; i++ {
		s, err := c.Open(ctx)
		if err != nil {
			return fmt.Errorf("open session of run %d: %w", len(a.rs)+1, err)
		}
		before := s.Snap()
		m0, b0 := memNow()
		p := runPhase(ctx, s.Op, calls, e.InFlight)
		m1, b1 := memNow()
		after := s.Snap()
		s.Close()
		if p.err != nil {
			return fmt.Errorf("a call failed in run %d: %w", len(a.rs)+1, p.err)
		}
		a.rs = append(a.rs, measure(c, p))
		a.durs = append(a.durs, micros(p.durs)...)
		a.calls += int64(calls)
		a.mallocs, a.allocBytes = a.mallocs+(m1-m0), a.allocBytes+(b1-b0)
		a.counters.Retransmits += after.Retransmits - before.Retransmits
		a.counters.WouldBlock += after.WouldBlock - before.WouldBlock
		a.counters.SessionsLost += after.SessionsLost - before.SessionsLost
		a.counters.Refused += after.Refused - before.Refused
		a.txBytes += after.TxBytes - before.TxBytes
		a.txUnits += after.TxUnits - before.TxUnits
		a.txKnown, a.unitsKnown = after.TxKnown, after.UnitsKnown
		a.maxSeen = max(a.maxSeen, p.maxSeen)
		if o.Slow {
			list, cnt := slowCalls(p, (len(a.rs)-1)*calls)
			a.over += cnt
			a.slow = append(a.slow, list...)
		}
		if c.Codec != nil {
			enc, dec := c.Codec()
			a.enc, a.dec = append(a.enc, enc), append(a.dec, dec)
		}
	}
	return nil
}

// finish writes the totals and the statistics of all runs into the entry and applies the validity rules
// of benchmarks-transports.md, section 4: a clean transport gives no retransmit and no lost session.
func (a *accum) finish(c *Cell, e *report.Entry, o Options, calls int) {
	e.Runs, e.CallsTotal, e.Counters, e.InFlightSeen = len(a.rs), a.calls, a.counters, a.maxSeen
	fill(e, c, a.rs)
	if a.unitsKnown {
		e.TxUnits = &a.txUnits
	}
	if a.txKnown {
		e.TxBytes = &a.txBytes
	}
	if a.calls > 0 {
		m, b := float64(a.mallocs)/float64(a.calls), float64(a.allocBytes)/float64(a.calls)
		e.Allocs, e.AllocBytes = &m, &b
	}
	if c.Codec != nil {
		e.EncodeNS, e.DecodeNS = stats.Summarize(a.enc), stats.Summarize(a.dec)
	}
	if o.Histogram || o.Slow {
		e.Histogram = stats.Histogram(a.durs)
	}
	if o.Slow {
		n := a.over
		e.Over100ms, e.SlowCalls = &n, a.slow[:min(len(a.slow), 12)]
	}
	if e.Counters.Retransmits != 0 || e.Counters.SessionsLost != 0 {
		invalid(e, "the transport was not clean: %d retransmits, %d sessions lost", e.Counters.Retransmits, e.Counters.SessionsLost)
	}
	if e.InFlight > 1 && e.InFlightSeen < e.InFlight {
		e.Notes = append(e.Notes, fmt.Sprintf("in_flight_max_seen %d is below %d", e.InFlightSeen, e.InFlight))
	}
}
