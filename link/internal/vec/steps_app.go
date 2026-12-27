package vec

import "fmt"

var appBuilders = map[string]builder{
	"publish": stepPublish, "call": stepCallStart, "cancel": stepCancel, "reply": stepReply, "ping": stepPing,
	"close": stepClose, "on_message": stepOn("on_message"), "on_request": stepOnRequest, "on_item": stepOn("on_item"),
	"item": stepItem, "end": stepEnd, "ritem": stepRItem, "consume": stepConsume,
}

// withResult parses key=value arguments followed by -> RESULT and hands them,
// with the result name, to f. f reads its keys and returns the step; a key it
// did not read is an error.
func withResult(a []string, f func(kv *args, want string) stepFn) (bool, stepFn, error) {
	front, back, ok := splitArrow(a)
	if !ok {
		return false, nil, fmt.Errorf("missing '-> RESULT'")
	}
	kv, err := keyValues(front)
	if err != nil {
		return false, nil, err
	}
	want, err := resultName(back, false)
	if err != nil {
		return false, nil, err
	}
	fn := f(kv, want)
	return true, fn, kv.done()
}

// ints reads several decimal keys; the first error is kept in kv.
func ints(kv *args, names ...string) []int {
	out := make([]int, len(names))
	for i, n := range names {
		v, err := num(kv.need(n))
		if err != nil {
			kv.errs = append(kv.errs, n+": "+err.Error())
		}
		out[i] = v
	}
	return out
}

func payload(kv *args) []byte {
	b, err := hexBytes(kv.need("payload"))
	if err != nil {
		kv.errs = append(kv.errs, err.Error())
	}
	return b
}

func stepPublish(a []string) (bool, stepFn, error) {
	return withResult(a, func(kv *args, want string) stepFn {
		n, ack, p := ints(kv, "ch", "id"), kv.need("ack"), payload(kv)
		acked, err := flag(ack)
		if err != nil {
			kv.errs = append(kv.errs, err.Error())
		}
		return func(x *runCtx) error {
			return x.expect("publish", want, x.c.Publish(n[0], n[1], acked, p, x.now))
		}
	})
}

func stepCancel(a []string) (bool, stepFn, error) {
	return withResult(a, func(kv *args, want string) stepFn {
		n := ints(kv, "call")
		return func(x *runCtx) error { return x.expect("cancel", want, x.c.Cancel(n[0], x.now)) }
	})
}

func stepReply(a []string) (bool, stepFn, error) {
	return withResult(a, func(kv *args, want string) stepFn {
		n, p := ints(kv, "call", "status"), payload(kv)
		return func(x *runCtx) error { return x.expect("reply", want, x.c.Reply(n[0], n[1], p, x.now)) }
	})
}

func stepPing(a []string) (bool, stepFn, error) {
	return withResult(a, func(kv *args, want string) stepFn {
		return func(x *runCtx) error { return x.expect("ping", want, x.c.Ping(x.now)) }
	})
}

func stepClose(a []string) (bool, stepFn, error) {
	return withResult(a, func(kv *args, want string) stepFn {
		n := ints(kv, "reason")
		return func(x *runCtx) error { return x.expect("close", want, x.c.Close(n[0], x.now)) }
	})
}

// stepOn builds on_message and on_item: the result of the handler from now on.
func stepOn(name string) builder {
	return func(a []string) (bool, stepFn, error) {
		front, back, ok := splitArrow(a)
		if !ok || len(front) != 0 {
			return false, nil, fmt.Errorf("expected '%s -> RESULT'", name)
		}
		want, err := resultName(back, true)
		return false, func(x *runCtx) error {
			if name == "on_item" {
				x.itemRes = results[want]
			} else {
				x.msgRes = results[want]
			}
			return nil
		}, err
	}
}

// stepOnRequest builds on_request [reply status=N payload=BYTES] -> RESULT.
func stepOnRequest(a []string) (bool, stepFn, error) {
	front, back, ok := splitArrow(a)
	if !ok {
		return false, nil, fmt.Errorf("missing '-> RESULT'")
	}
	want, err := resultName(back, true)
	if err != nil {
		return false, nil, err
	}
	var act *replyAction
	if len(front) > 0 {
		if front[0] != "reply" {
			return false, nil, fmt.Errorf("expected 'reply status=N payload=BYTES' or nothing before '->'")
		}
		kv, err := keyValues(front[1:])
		if err != nil {
			return false, nil, err
		}
		n, p := ints(kv, "status"), payload(kv)
		act = &replyAction{n[0], p}
		if err := kv.done(); err != nil {
			return false, nil, err
		}
	}
	return false, func(x *runCtx) error { x.reqRes, x.reply = results[want], act; return nil }, nil
}
