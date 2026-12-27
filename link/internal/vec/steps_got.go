package vec

import (
	"bytes"
	"fmt"
	"strings"
)

// stepGot builds the got lines: message, request, result, event, item, ritem.
// A key that the line does not write is not compared.
func stepGot(a []string) (bool, stepFn, error) {
	if len(a) == 0 {
		return false, nil, fmt.Errorf("got what?")
	}
	kind, rest := a[0], a[1:]
	name := ""
	if kind == "event" {
		if len(rest) == 0 || !knownEvents[rest[0]] {
			return false, nil, fmt.Errorf("unknown event in %q", strings.Join(a, " "))
		}
		name, rest = rest[0], rest[1:]
	} else if kind != "message" && kind != "request" && kind != "result" && kind != "item" && kind != "ritem" {
		return false, nil, fmt.Errorf("unknown callback %q", kind)
	}
	kv, err := keyValues(rest)
	if err != nil {
		return false, nil, err
	}
	want := map[string]string{}
	for _, k := range []string{"ch", "id", "ack", "call", "deadline", "status", "payload", "arg"} {
		if v, ok := kv.opt(k); ok {
			want[k] = v
		}
	}
	if err := kv.done(); err != nil {
		return false, nil, err
	}
	return false, func(x *runCtx) error { return x.got(kind, name, want) }, nil
}

// got pops the oldest callback and compares every key the line wrote.
func (x *runCtx) got(kind, name string, want map[string]string) error {
	label := kind
	if name != "" {
		label += " " + name
	}
	r, err := x.pop(label)
	if err != nil {
		return err
	}
	if r.kind != kind || (kind == "event" && eventNames[r.ev.Code] != name) {
		return x.fail("expected a callback %q, the oldest recorded one is: %s", label, r.render())
	}
	have := map[string]string{"ch": fmt.Sprint(r.ch), "id": fmt.Sprint(r.id), "call": fmt.Sprint(r.call),
		"deadline": fmt.Sprint(r.deadline), "status": fmt.Sprint(r.status), "ack": fmt.Sprint(b2i(r.ack)),
		"arg": eventArg(r.ev)}
	if kind == "event" {
		have["status"] = fmt.Sprint(r.ev.Arg2)
	}
	var diffs []string
	for k, w := range want {
		if k == "payload" {
			b, err := hexBytes(w)
			if err != nil {
				return err
			}
			if !bytes.Equal(b, r.payload) {
				diffs = append(diffs, "payload: "+explain(b, r.payload))
			}
		} else if have[k] != w {
			diffs = append(diffs, fmt.Sprintf("%s: expected %s, got %s", k, w, have[k]))
		}
	}
	if len(diffs) > 0 {
		return x.fail("got %s: %s [recorded: %s]", label, strings.Join(diffs, "; "), r.render())
	}
	return nil
}
