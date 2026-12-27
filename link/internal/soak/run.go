package soak

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
)

// Summary is what a run reports.
type Summary struct {
	Messages    int
	Duration    time.Duration
	Retransmits uint32
	PacketsOut  uint32
	Lost        uint32 // sessions lost
}

// nonzero lists the counters that are not 0, by name, for the log of a failed run.
func nonzero(c link.Counters) string {
	var s string
	for i, v := range c {
		if v != 0 {
			s += fmt.Sprintf(" %s=%d", core.Counter(i), v)
		}
	}
	return s
}

// String is the line of the soak: messages, duration, retransmits.
func (s Summary) String() string {
	return fmt.Sprintf("messages=%d duration=%s retransmits=%d packets_out=%d sessions_lost=%d",
		s.Messages, s.Duration.Round(time.Millisecond), s.Retransmits, s.PacketsOut, s.Lost)
}

// Run drives the plan between two open links in both directions at once and
// checks that every acknowledged message, call and stream item arrived exactly
// once and in order per channel. Failures are reported on t.
func Run(ctx context.Context, t testing.TB, a, b link.Link, p Plan) Summary {
	t.Helper()
	sctx, stop := context.WithCancel(ctx)
	dctx, abort := context.WithCancel(ctx)
	defer abort()
	ca, cb := Serve(sctx, t, a), Serve(sctx, t, b)
	start := time.Now()
	var wg sync.WaitGroup
	for _, from := range []link.Link{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			drive(dctx, t, from, p)
		}()
	}
	done := make(chan struct{})
	go watch(t, []link.Link{a, b}, abort, done)
	wg.Wait()
	close(done)
	elapsed := time.Since(start)
	time.Sleep(200 * time.Millisecond) // a duplicate that arrives late would be counted now
	stop()
	ca.Wait()
	cb.Wait()
	ca.Verify(p)
	cb.Verify(p)
	if t.Failed() {
		for i, l := range []link.Link{a, b} {
			t.Logf("link %c: %s", 'a'+i, nonzero(l.Counters()))
		}
	}
	s := Summary{Messages: p.Messages(), Duration: elapsed}
	for _, l := range []link.Link{a, b} {
		c := l.Counters()
		s.Retransmits += c.Get(core.Retransmits)
		s.PacketsOut += c.Get(core.PacketsOut)
		s.Lost += c.Get(core.SessionsLost)
	}
	return s
}
