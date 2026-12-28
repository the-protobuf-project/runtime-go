package link_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/soak"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// TestRecordsOfBothEndsJoinOverALossyWire (tracing-tests.md, T7): 1,000 calls in both directions over a wire that
// drops, repeats, reorders, delays and corrupts units, with a recorder at each end. Every call that finished at
// its issuer is joined with the record of the other end by (caller nonce, call id); each record has its moments in
// order on the clock of its own end; and, since the two links share one process and so one trace.Now, the moments
// of the two ends are in the order of the causes: a request is sent before it arrives, a reply is queued before it
// arrives. Production code never compares the clocks of two ends; the test may, as one clock serves both.
func TestRecordsOfBothEndsJoinOverALossyWire(t *testing.T) {
	const calls, workers = 1000, 8
	ra, rb := trace.NewRecorder(2*calls, nil), trace.NewRecorder(2*calls, nil)
	c := func(r *trace.Recorder) link.Config {
		c := soak.Config()
		link.WithTrace(r, trace.DefaultMask)(&c)
		return c
	}
	imp := memory.Impairment{Drop: 0.03, Repeat: 0.03, Reorder: 0.03, Delay: 0.03, Corrupt: 0.01, Seed: 20261228,
		DelayMin: time.Millisecond, DelayMax: 20 * time.Millisecond, ReorderHold: 20 * time.Millisecond}
	p := newPairCfg(t, c(ra), c(rb), memory.WithImpairment(imp))
	echo := func(_ context.Context, r link.Request) (any, error) { return r.Bytes(), nil }
	for _, l := range []link.Link{p.a, p.b} {
		stop, err := l.Serve(method, echo)
		if err != nil {
			t.Fatal(err)
		}
		defer stop()
	}
	cx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	var next, failed atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1))
				if i > calls {
					return
				}
				from := p.a
				if i%3 == 0 {
					from = p.b // a third of the calls go the other way
				}
				var out []byte
				cc, cancel := context.WithTimeout(cx, 30*time.Second)
				if err := from.Call(cc, method, make([]byte, 4+i%500), &out); err != nil {
					if failed.Add(1) == 1 {
						t.Logf("the first failure: %v", err)
					}
				}
				cancel()
			}
		}()
	}
	wg.Wait()
	for end := time.Now().Add(30 * time.Second); (ra.Open() > 0 || rb.Open() > 0) && time.Now().Before(end); {
		time.Sleep(10 * time.Millisecond)
	}
	fa, fb := ra.Finished(), rb.Finished()
	joined := trace.Join(fa, fb)
	var finished, matched, retx, ordered int
	for _, j := range joined {
		r := j.Issuer
		if r == nil || r.Kind != trace.KindCall {
			continue
		}
		if !r.Ended() {
			t.Errorf("a finished record has no DONE: %+v", r.Key())
			continue
		}
		finished++
		if st, _ := r.Status(); st != 0 {
			continue // a call that ended with a status: it may never have reached the callee
		}
		if !j.Matched() {
			t.Errorf("call %+v finished OK and has no record of the callee", j.Key)
			continue
		}
		matched++
		retx += r.Retransmissions()
		if err := consistent(j); err != nil {
			t.Errorf("call %+v: %v", j.Key, err)
			continue
		}
		ordered++
	}
	var strays int
	for _, j := range joined {
		if j.Issuer == nil && j.Server != nil && j.Server.Kind == trace.KindCall {
			strays++
		}
	}
	t.Logf("join: calls=%d failed=%d finished=%d joined=%d consistent=%d retransmitted_packets=%d callee_only=%d records=%d+%d",
		calls, failed.Load(), finished, matched, ordered, retx, strays, len(fa), len(fb))
	if finished < calls*9/10 || matched != ordered || int64(finished) < calls-failed.Load() {
		t.Fatalf("finished %d of %d calls, joined %d, consistent %d", finished, calls, matched, ordered)
	}
	if retx == 0 {
		t.Error("a lossy wire made no retransmission: the test does not test what it says")
	}
}

// consistent checks the moments of the two records of one call.
func consistent(j trace.Joined) error {
	for _, r := range []*trace.Record{j.Issuer, j.Server} {
		for i := 1; i < len(r.Moments); i++ {
			if r.Moments[i].AtNs < r.Moments[i-1].AtNs || r.Moments[i].N <= r.Moments[i-1].N {
				return fmt.Errorf("side %d: moment %d (%v) is before moment %d (%v)", r.Side, i, r.Moments[i].Code, i-1, r.Moments[i-1].Code)
			}
		}
	}
	first := func(r *trace.Record, c trace.Code, kind int) (trace.Event, error) {
		e, ok := r.Moment(c, kind)
		if !ok {
			return e, fmt.Errorf("side %d has no %v", r.Side, c)
		}
		return e, nil
	}
	start, err := first(j.Issuer, trace.Start, 1)
	if err != nil {
		return err
	}
	in, err := first(j.Server, trace.In, 1)
	if err != nil {
		return err
	}
	queued, err := first(j.Server, trace.ReplyQueued, -1)
	if err != nil {
		return err
	}
	reply, err := first(j.Issuer, trace.In, 2)
	if err != nil {
		return err
	}
	done, err := first(j.Issuer, trace.Done, -1)
	if err != nil {
		return err
	}
	if !(start.AtNs <= in.AtNs && in.AtNs <= queued.AtNs && queued.AtNs <= reply.AtNs && reply.AtNs <= done.AtNs) {
		return fmt.Errorf("START %d, IN %d, REPLY_QUEUED %d, IN of the reply %d, DONE %d are not in the order of the causes",
			start.AtNs, in.AtNs, queued.AtNs, reply.AtNs, done.AtNs)
	}
	if !j.Server.Ended() {
		return fmt.Errorf("the callee's record has no DONE")
	}
	if start.MyNonce != in.PeerNonce || start.PeerNonce != in.MyNonce || start.CallID != in.CallID {
		return fmt.Errorf("the two ends name the call differently")
	}
	return nil
}
