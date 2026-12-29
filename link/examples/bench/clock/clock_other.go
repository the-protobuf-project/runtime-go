//go:build !windows

package clock

import "time"

var start = time.Now()

// Now returns the moment now.
func Now() Mark { return Mark(time.Since(start)) }
