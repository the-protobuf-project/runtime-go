package soak

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

// stall is how long a run may go without any message moving before the watchdog
// reports it. A run takes under a minute and its slowest step is far below this.
const stall = 20 * time.Second

// moved counts the steps of the workload that finished: a publish, a call, an
// item sent or taken. The watchdog compares it with its last reading.
var moved atomic.Uint64

// tick records that the workload made progress.
func tick() { moved.Add(1) }

// dumper is what a link of this module can say about itself; another Link has no dump.
type dumper interface{ DebugState() string }

// watch fails the test and calls abort when moved stands still for [stall] while
// the run is not over: it reports the state of both links and the counters, so that
// a hang ends with the evidence and not with a timeout of the test binary. It
// returns when stop is closed.
func watch(t testing.TB, links []link.Link, abort context.CancelFunc, stop <-chan struct{}) {
	last, since := moved.Load(), time.Now()
	tk := time.NewTicker(time.Second)
	defer tk.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tk.C:
		}
		if n := moved.Load(); n != last {
			last, since = n, time.Now()
			continue
		}
		if time.Since(since) < stall {
			continue
		}
		msg := fmt.Sprintf("the soak made no progress for %s (%d steps done); state of both links:", stall, last)
		for i, l := range links {
			msg += fmt.Sprintf("\nlink %c:%s", 'a'+i, nonzero(l.Counters()))
			if d, ok := l.(dumper); ok {
				msg += "\n" + d.DebugState()
			}
		}
		t.Error(msg)
		abort()
		return
	}
}
