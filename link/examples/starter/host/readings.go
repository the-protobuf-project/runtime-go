package host

import (
	"context"
	"sync"
	"time"

	thermov1 "example.test/gen/acme/thermo/v1"
)

// The ramp of the device: hundredths of a degree, from 10.00 up to 149.99 and then
// 10.00 again.
const (
	rampLow  = 1000
	rampHigh = 14999
)

// next is the reading that follows v on the ramp.
func next(v int32) int32 {
	if v >= rampHigh {
		return rampLow
	}
	return v + 1
}

// readings is what the host got from the topic PublishReading: the value of each
// reading and when it arrived.
type readings struct {
	mu      sync.Mutex
	vals    []int32
	at      []time.Time
	ordered bool // every reading was the next one of the ramp
}

func newReadings() *readings { return &readings{ordered: true} }

// collect takes the readings of ch until it is closed.
func (r *readings) collect(ch <-chan *thermov1.PublishReadingRequest) {
	for m := range ch {
		v := m.GetReading().GetCentiCelsius()
		r.mu.Lock()
		if n := len(r.vals); n > 0 && v != next(r.vals[n-1]) {
			r.ordered = false
		}
		r.vals = append(r.vals, v)
		r.at = append(r.at, time.Now())
		r.mu.Unlock()
	}
}

// count is the number of readings so far.
func (r *readings) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.vals)
}

// value is the reading number i (from 0) and the moment it arrived.
func (r *readings) value(i int) (int32, time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.vals[i], r.at[i]
}

// inOrder reports whether every reading was the next one of the ramp.
func (r *readings) inOrder() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ordered
}

// waitCount waits until n readings have arrived, or ctx ends.
func (r *readings) waitCount(ctx context.Context, n int) error {
	t := time.NewTicker(5 * time.Millisecond)
	defer t.Stop()
	for r.count() < n {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
	return nil
}
