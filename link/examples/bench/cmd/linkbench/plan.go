package main

import (
	"fmt"
	"slices"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/cells"
)

// expand turns the --case switches into the cases to run (benchmarks-transports.md, section 6): "all" is echo.N for every N of
// --sizes, and feed.200 and sink.200, at 1 in flight; at 8 in flight it is echo.12 and echo.1024. The case echo.12.reading250
// is run only when it is named, with --reading-period-ms 250, and then no other case may be run in that invocation.
func expand(o *options) ([]cells.Case, error) {
	var out []cells.Case
	add := func(c cells.Case) {
		if !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	for _, name := range o.cases {
		if name != "all" {
			c, err := cells.ParseCase(name)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", errUsage, err)
			}
			add(c)
			continue
		}
		for _, n := range o.sizes {
			if o.inFlight == 1 || n == 12 || n == 1024 {
				add(cells.Case{Kind: cells.Echo, N: n})
			}
		}
		if o.inFlight == 1 && slices.Contains(o.sizes, 200) {
			add(cells.Case{Kind: cells.Feed, N: 200})
			add(cells.Case{Kind: cells.Sink, N: 200})
		}
	}
	for _, c := range out {
		switch {
		case c.Reading != (o.reading == 250):
			return nil, fmt.Errorf("%w: the case %s goes with --reading-period-ms %d only", errUsage, c.Name(), map[bool]int{true: 250, false: 0}[c.Reading])
		case c.Streams() && o.inFlight != 1:
			return nil, fmt.Errorf("%w: the case %s is taken at 1 in flight only", errUsage, c.Name())
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: no case to run", errUsage)
	}
	return out, nil
}
