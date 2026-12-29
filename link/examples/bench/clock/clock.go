// Package clock is the clock of the benchmarks: monotonic, and fine enough for one call. The clock of package time is that on
// macOS and Linux; on Windows it advances in steps of up to some milliseconds, so the performance counter is read there.
package clock

import "time"

// Mark is a moment, in nanoseconds from an unknown start. Only the difference of two marks means something.
type Mark int64

// Since returns the time from m to now.
func (m Mark) Since() time.Duration { return Now().Sub(m) }

// Sub returns the time from b to m.
func (m Mark) Sub(b Mark) time.Duration { return time.Duration(m - b) }
