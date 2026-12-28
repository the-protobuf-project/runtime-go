package sim

import (
	"sync"

	"github.com/the-protobuf-project/runtime-go/link/can"
)

// Clock is a [can.Clock] that the test advances: nothing moves until [Clock.Advance].
type Clock struct {
	mu     sync.Mutex
	now    uint64
	alarms []*alarm
}

type alarm struct {
	at uint64
	ch chan struct{}
}

var _ can.Clock = (*Clock)(nil)

// NewClock makes a clock at 1 ms (a clock is never at 0).
func NewClock() *Clock { return &Clock{now: 1} }

// Now is the time in milliseconds.
func (c *Clock) Now() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Alarm returns a channel that is closed when the clock reaches at.
func (c *Clock) Alarm(at uint64) (<-chan struct{}, func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	a := &alarm{at: at, ch: make(chan struct{})}
	if at <= c.now {
		close(a.ch)
		return a.ch, func() {}
	}
	c.alarms = append(c.alarms, a)
	return a.ch, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		for i, x := range c.alarms {
			if x == a {
				c.alarms = append(c.alarms[:i], c.alarms[i+1:]...)
				return
			}
		}
	}
}

// Advance moves the clock on by ms and fires the alarms that are due.
func (c *Clock) Advance(ms uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now += ms
	keep := c.alarms[:0]
	for _, a := range c.alarms {
		if a.at <= c.now {
			close(a.ch)
		} else {
			keep = append(keep, a)
		}
	}
	c.alarms = keep
}
