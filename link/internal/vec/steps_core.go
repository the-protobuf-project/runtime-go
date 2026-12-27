package vec

import (
	"bytes"
	"fmt"
)

type stepFn = func(*runCtx) error

// builder turns the arguments of one step line into the step: whether it
// enters the core, and what it does.
type builder func(a []string) (enter bool, fn stepFn, err error)

// builders is the table of every step of "linkvec 1" by its keyword.
var builders map[string]builder

func init() {
	builders = map[string]builder{
		"now": stepNow, "clock": stepClock, "up": stepUp, "down": stepDown, "set_mtu": stepSetMTU,
		"nonce": stepNonce, "rx": stepRx, "tx": stepTx, "ephemeral": stepSecurity, "send_counter": stepSecurity,
		"got": stepGot, "state": stepState, "count": stepCount, "deadline": stepDeadline,
	}
	for k, b := range appBuilders {
		builders[k] = b
	}
}

// one returns the single argument of a step line.
func one(a []string) (string, error) {
	if len(a) != 1 {
		return "", fmt.Errorf("expected one argument, found %d", len(a))
	}
	return a[0], nil
}

func stepNow(a []string) (bool, stepFn, error) {
	s, err := one(a)
	if err != nil {
		return false, nil, err
	}
	ms, err := u64(s)
	return true, func(x *runCtx) error {
		if aerr := x.advance(ms); aerr != nil {
			return aerr
		}
		return x.ok("now", x.c.Tick(x.now))
	}, err
}

func stepClock(a []string) (bool, stepFn, error) {
	s, err := one(a)
	if err != nil {
		return false, nil, err
	}
	ms, err := u64(s)
	return false, func(x *runCtx) error { return x.advance(ms) }, err
}

func stepUp(a []string) (bool, stepFn, error) {
	s, err := one(a)
	if err != nil {
		return false, nil, err
	}
	n, err := hex32(s)
	return true, func(x *runCtx) error { return x.ok("up", x.c.TransportUp(n, x.now)) }, err
}

func stepDown(a []string) (bool, stepFn, error) {
	if len(a) != 0 {
		return false, nil, fmt.Errorf("unexpected arguments: %v", a)
	}
	return true, func(x *runCtx) error { return x.ok("down", x.c.TransportDown(x.now)) }, nil
}

func stepSetMTU(a []string) (bool, stepFn, error) {
	s, err := one(a)
	if err != nil {
		return false, nil, err
	}
	n, err := num(s)
	return true, func(x *runCtx) error { return x.ok("set_mtu", x.c.SetMTU(n, x.now)) }, err
}

// stepNonce queues one more nonce for the restarts; it does not enter the core.
func stepNonce(a []string) (bool, stepFn, error) {
	s, err := one(a)
	if err != nil {
		return false, nil, err
	}
	n, err := hex32(s)
	return false, func(x *runCtx) error { x.nonces = append(x.nonces, n); return nil }, err
}

func stepRx(a []string) (bool, stepFn, error) {
	s, err := one(a)
	if err != nil {
		return false, nil, err
	}
	b, err := hexBytes(s)
	return true, func(x *runCtx) error { return x.ok("rx", x.c.Receive(b, x.now)) }, err
}

// stepTx asks for one unit: exactly these bytes, or nothing for "tx -".
func stepTx(a []string) (bool, stepFn, error) {
	s, err := one(a)
	if err != nil {
		return false, nil, err
	}
	want, err := hexBytes(s)
	return true, func(x *runCtx) error {
		n, perr := x.c.PollSend(x.buf, x.now)
		if perr != nil {
			return x.expect("tx", "OK", perr)
		}
		if n < 0 || n > len(x.buf) {
			return x.fail("tx: PollSend returned %d", n)
		}
		if got := x.buf[:n]; !bytes.Equal(got, want) {
			what := "a unit"
			if len(want) == 0 {
				what = "nothing"
			}
			return x.fail("tx: expected %s; %s", what, explain(want, got))
		}
		return nil
	}, err
}

// stepSecurity parses ephemeral KEY and send_counter HEX8, which only a case with
// security=required uses; such a case is skipped before any step runs.
func stepSecurity(a []string) (bool, stepFn, error) {
	if _, err := one(a); err != nil {
		return false, nil, err
	}
	return false, func(x *runCtx) error { return x.fail("a security step in a case without security=required") }, nil
}
