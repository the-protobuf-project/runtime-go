package can

import "time"

// Clock is the time of the binding: milliseconds, never 0, and an alarm. The engine's four
// timeouts and the recovery wait run on it. [RealClock] is the default; the simulated
// bus has a clock that the test advances.
type Clock interface {
	// Now is the time in milliseconds; it never goes back and is never 0.
	Now() uint64
	// Alarm returns a channel that is closed when Now reaches at (at once if it has), and a
	// function that releases it.
	Alarm(at uint64) (<-chan struct{}, func())
}

type realClock struct{ start time.Time }

// RealClock is the clock of the machine: milliseconds since it was made, plus 1.
func RealClock() Clock { return realClock{time.Now()} }

func (c realClock) Now() uint64 { return uint64(time.Since(c.start)/time.Millisecond) + 1 }

func (c realClock) Alarm(at uint64) (<-chan struct{}, func()) {
	ch := make(chan struct{})
	d := time.Duration(0)
	if now := c.Now(); at > now {
		d = time.Duration(at-now) * time.Millisecond
	}
	t := time.AfterFunc(d, func() { close(ch) })
	return ch, func() { t.Stop() }
}
