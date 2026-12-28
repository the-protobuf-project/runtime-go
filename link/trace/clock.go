package trace

import "time"

var epoch = time.Now()

// Now returns the monotonic stamp that the link layer puts in AtNs: nanoseconds
// since this program loaded the package, never 0. The ends of two links in one
// program share it, so their events compare; two programs do not, and the join
// does not compare them (docs/tracing.md, section 2).
func Now() int64 { return int64(time.Since(epoch)) + 1 }
