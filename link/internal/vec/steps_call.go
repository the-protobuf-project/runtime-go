package vec

import (
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// stepCallStart builds: call ch=N id=N deadline=MS payload=BYTES -> OK call=N
// or -> RESULT.
func stepCallStart(a []string) (bool, stepFn, error) {
	front, back, ok := splitArrow(a)
	if !ok || len(back) == 0 || len(back) > 2 {
		return false, nil, fmt.Errorf("expected '-> RESULT' or '-> OK call=N'")
	}
	wantCall := -1
	if len(back) == 2 {
		kv, err := keyValues(back[1:])
		if err != nil || back[0] != "OK" {
			return false, nil, fmt.Errorf("only OK carries call=N")
		}
		if wantCall, err = num(kv.need("call")); err != nil {
			return false, nil, err
		}
		if err := kv.done(); err != nil {
			return false, nil, err
		}
	}
	return withResult(append(append([]string{}, front...), "->", back[0]), func(kv *args, want string) stepFn {
		n, p := ints(kv, "ch", "id", "deadline"), payload(kv)
		return func(x *runCtx) error {
			id, err := x.c.Call(n[0], n[1], n[2], p, x.now)
			if xerr := x.expect("call", want, err); xerr != nil {
				return xerr
			}
			if wantCall >= 0 && id != wantCall {
				return x.fail("call: expected call id %d, got %d", wantCall, id)
			}
			return nil
		}
	})
}

func stepItem(a []string) (bool, stepFn, error) {
	return withResult(a, func(kv *args, want string) stepFn {
		n, p := ints(kv, "call"), payload(kv)
		return func(x *runCtx) error { return x.expect("item", want, x.c.Item(n[0], p, x.now)) }
	})
}

func stepEnd(a []string) (bool, stepFn, error) {
	return withResult(a, func(kv *args, want string) stepFn {
		n := ints(kv, "call")
		return func(x *runCtx) error { return x.expect("end", want, x.c.End(n[0], x.now)) }
	})
}

func stepRItem(a []string) (bool, stepFn, error) {
	return withResult(a, func(kv *args, want string) stepFn {
		n, p := ints(kv, "call"), payload(kv)
		return func(x *runCtx) error { return x.expect("ritem", want, x.c.RItem(n[0], p, x.now)) }
	})
}

// stepConsume builds: consume side=caller|callee call=N n=N -> RESULT.
func stepConsume(a []string) (bool, stepFn, error) {
	return withResult(a, func(kv *args, want string) stepFn {
		side := core.Caller
		switch s := kv.need("side"); s {
		case "caller":
		case "callee":
			side = core.Callee
		default:
			kv.errs = append(kv.errs, "side is caller or callee: "+s)
		}
		n := ints(kv, "call", "n")
		return func(x *runCtx) error { return x.expect("consume", want, x.c.Consume(side, n[0], n[1], x.now)) }
	})
}
