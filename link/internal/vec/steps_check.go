package vec

import (
	"fmt"
	"strings"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// stepState builds: state CLOSED|HELLO|ESTABLISHED|OPEN.
func stepState(a []string) (bool, stepFn, error) {
	s, err := one(a)
	if err != nil {
		return false, nil, err
	}
	if s != "CLOSED" && s != "HELLO" && s != "ESTABLISHED" && s != "OPEN" {
		return false, nil, fmt.Errorf("unknown state %q", s)
	}
	return false, func(x *runCtx) error {
		if got := x.c.State().String(); got != s {
			return x.fail("state: expected %s, got %s", s, got)
		}
		return nil
	}, nil
}

// stepCount builds: count NAME=N ... Every named counter must have exactly
// this value; the security counters of spec 3.6 are 0 in this build.
func stepCount(a []string) (bool, stepFn, error) {
	if len(a) == 0 {
		return false, nil, fmt.Errorf("count what?")
	}
	type want struct {
		name string
		n    uint64
	}
	var ws []want
	for _, t := range a {
		name, v, ok := strings.Cut(t, "=")
		_, known := counterByName(name)
		if !ok || (!known && !securityCounters[name]) {
			return false, nil, fmt.Errorf("unknown counter in %q", t)
		}
		n, err := u64(v)
		if err != nil {
			return false, nil, err
		}
		ws = append(ws, want{name, n})
	}
	return false, func(x *runCtx) error {
		var bad []string
		for _, w := range ws {
			var got uint64
			if c, ok := counterByName(w.name); ok {
				got = uint64(x.c.Counter(c))
			}
			if got != w.n {
				bad = append(bad, fmt.Sprintf("%s: expected %d, got %d", w.name, w.n, got))
			}
		}
		if len(bad) > 0 {
			return x.fail("count: %s", strings.Join(bad, "; "))
		}
		return nil
	}, nil
}

// stepDeadline builds: deadline MS or deadline -.
func stepDeadline(a []string) (bool, stepFn, error) {
	s, err := one(a)
	if err != nil {
		return false, nil, err
	}
	want, none := uint64(0), s == "-"
	if !none {
		if want, err = u64(s); err != nil {
			return false, nil, err
		}
	}
	return false, func(x *runCtx) error {
		got := x.c.NextDeadline()
		gotNone := got == core.NoDeadline
		if gotNone != none || (!none && got != want) {
			return x.fail("deadline: expected %s, got %s", dl(want, none), dl(got, gotNone))
		}
		return nil
	}, nil
}

func dl(v uint64, none bool) string {
	if none {
		return "none"
	}
	return fmt.Sprint(v)
}
