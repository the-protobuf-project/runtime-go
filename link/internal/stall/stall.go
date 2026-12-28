// Package stall measures the round trip of calls while the other end publishes
// an acknowledged reading on a period: the workload of link#22, run over any
// transport by the tests of that transport. It is test support.
package stall

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/soak"
)

var (
	// Echo is the method the device serves.
	Echo = link.Method{ID: 33, Channel: 2, Deadline: 8 * time.Second}
	// Reading is the acknowledged topic the device publishes.
	Reading = link.Topic{ID: 32, Channel: 1, Acknowledged: true}
)

// Config is the configuration of a link of the runs: the soak configuration with
// the table of two names of the thermometer of runtime-cpp (examples/thermometer:
// SetInterval is id 33 on channel 2, the reading id 32 on channel 1, raw
// payloads) and the given ack timeout.
func Config(ack time.Duration) link.Config {
	c := soak.Config()
	link.WithNames(link.Names{Count: 2, Digests: []uint32{0, 0x1111, 0x7E31}}, 0)(&c)
	link.WithTimeouts(ack, 0, 0)(&c)
	return c
}

// RigConfig is [Config] with the table of three names of the test rig of the C++
// MQTT driver (docs/mqtt.md section 7).
func RigConfig(ack time.Duration) link.Config {
	c := Config(ack)
	link.WithNames(link.Names{Count: 3, Digests: []uint32{0, 0x09E263A3, 0x38EFEE64, 0x14BBBE7F}}, 0xBCA9AFE5)(&c)
	return c
}

// Result is what one run measured.
type Result struct {
	Pair, Period       string
	Calls              int
	P50, P90, P99, Max time.Duration
	Over100            int
	Readings           int64
	Slow               []Slow // calls above 100 ms, in order
}

// Slow is one call above 100 ms: when it began (from the start of the run) and how long it took.
type Slow struct {
	At, Took time.Duration
	N        int
}

// String is one row of the table of runs.
func (r Result) String() string {
	return fmt.Sprintf("%-28s period=%-6s calls=%-6d p50=%-9v p90=%-9v p99=%-9v max=%-9v over100ms=%d readings=%d",
		r.Pair, r.Period, r.Calls, r.P50, r.P90, r.P99, r.Max, r.Over100, r.Readings)
}

// Device makes dev serve Echo and, when period is above 0, publish an
// acknowledged reading every period, until stop is called or ctx ends.
func Device(ctx context.Context, dev link.Link, period time.Duration) (stop func(), err error) {
	unserve, err := link.Serve(dev, Echo, func(_ context.Context, q []byte) ([]byte, error) { return q, nil })
	if err != nil {
		return nil, err
	}
	pctx, cancel := context.WithCancel(ctx)
	if period > 0 {
		go func() {
			for tk := time.NewTicker(period); ; {
				select {
				case <-tk.C:
					c, done := context.WithTimeout(pctx, 5*time.Second)
					_ = dev.Publish(c, Reading, []byte{1, 2, 3, 4, 5, 6, 7, 8})
					done()
				case <-pctx.Done():
					return
				}
			}
		}()
	}
	return func() { cancel(); unserve() }, nil
}

// Run makes n calls in a row from host to dev while dev publishes a reading
// every period (0: none), and times each call. The host must not be asked for
// anything else; both links must be open. A nil dev is a device of another
// program that serves Echo and publishes the readings itself.
func Run(ctx context.Context, pair string, host, dev link.Link, n int, period time.Duration) (Result, error) {
	if dev != nil {
		stop, err := Device(ctx, dev, period)
		if err != nil {
			return Result{}, err
		}
		defer stop()
	}
	sub, err := host.Subscribe(ctx, Reading)
	if err != nil {
		return Result{}, err
	}
	var got atomic.Int64
	go func() {
		for range sub {
			got.Add(1)
		}
	}()
	res := Result{Pair: pair, Period: period.String(), Calls: n}
	if period == 0 {
		res.Period = "none"
	}
	took := make([]time.Duration, 0, n)
	begin := time.Now()
	ms := uint32(period / time.Millisecond) // SetInterval: the interval a thermometer device publishes at
	if ms == 0 {
		ms = 3600000
	}
	req := []byte{byte(ms), byte(ms >> 8), byte(ms >> 16), byte(ms >> 24)}
	for i := 0; i < n; i++ {
		t0 := time.Now()
		c, done := context.WithTimeout(ctx, 8*time.Second)
		_, err := link.Call[[]byte, []byte](c, host, Echo, req)
		done()
		if err != nil {
			return res, fmt.Errorf("call %d: %w", i, err)
		}
		d := time.Since(t0)
		took = append(took, d)
		if d > 100*time.Millisecond {
			res.Over100++
			res.Slow = append(res.Slow, Slow{t0.Sub(begin), d, i})
		}
	}
	res.Readings = got.Load()
	slices.Sort(took)
	at := func(p float64) time.Duration { return took[min(n-1, int(float64(n)*p))] }
	res.P50, res.P90, res.P99, res.Max = at(.5), at(.9), at(.99), took[n-1]
	return res, nil
}
