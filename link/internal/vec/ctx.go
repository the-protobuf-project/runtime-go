package vec

import (
	"errors"
	"fmt"
	"strings"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// errNotImplemented is returned by a step whose core call has no body yet; Run
// turns it into a skip.
var errNotImplemented = errors.New("core: not implemented")

// rec is a callback that the core made, recorded in the order it happened.
type rec struct {
	kind                           string // message, request, item, ritem, result, event
	ch, id, call, deadline, status int
	ack                            bool
	payload                        []byte
	ev                             core.Event
}

// render writes the record in the syntax of a got line, without the word got.
func (r rec) render() string {
	switch r.kind {
	case "message":
		return fmt.Sprintf("message ch=%d id=%d ack=%d payload=%s", r.ch, r.id, b2i(r.ack), show(r.payload))
	case "request":
		return fmt.Sprintf("request ch=%d id=%d call=%d deadline=%d payload=%s", r.ch, r.id, r.call, r.deadline, show(r.payload))
	case "item", "ritem":
		return fmt.Sprintf("%s call=%d payload=%s", r.kind, r.call, show(r.payload))
	case "result":
		return fmt.Sprintf("result call=%d status=%d payload=%s", r.call, r.status, show(r.payload))
	}
	s := "event " + eventNames[r.ev.Code] + " arg=" + eventArg(r.ev)
	if r.ev.Code == core.EventStreamFailed {
		s += fmt.Sprintf(" status=%d", r.ev.Arg2)
	}
	return s
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// replyAction is what the request handler does first: it calls Reply.
type replyAction struct {
	status  int
	payload []byte
}

// runCtx is what one run of one link case holds: the core, the clock, the
// record of callbacks, the nonce queue and the handler results. It is the
// core.Listener of the link under test.
type runCtx struct {
	c       *core.Core
	now     uint64
	recs    []rec
	nonces  []uint32
	buf     []byte
	ignored map[string]bool
	cbErr   error // the first failure raised inside a callback

	eph [][32]byte // the queue of ephemeral keys of the step ephemeral (vectors.md, "Protected sessions")

	msgRes, reqRes, itemRes error
	reply                   *replyAction
}

func (x *runCtx) fail(format string, a ...any) error { return fmt.Errorf(format, a...) }

func (x *runCtx) cbFail(format string, a ...any) {
	if x.cbErr == nil {
		x.cbErr = fmt.Errorf(format, a...)
	}
}

// advance sets the clock; it never goes back.
func (x *runCtx) advance(ms uint64) error {
	if ms < x.now {
		return x.fail("the clock goes back: %d after %d", ms, x.now)
	}
	x.now = ms
	return nil
}

// expect fails when the result of a call is not the one the step states.
func (x *runCtx) expect(label, want string, got error) error {
	if errors.Is(got, core.ErrNotImplemented) {
		return errNotImplemented
	}
	if g := nameOf(got); g != want {
		return x.fail("%s: expected result %s, got %s", label, want, g)
	}
	return nil
}

// ok is expect for a step that has no result in the file: the call must succeed.
func (x *runCtx) ok(label string, got error) error { return x.expect(label, "OK", got) }

func (x *runCtx) nextNonce() uint32 {
	if len(x.nonces) == 0 {
		x.cbFail("the core asked for a nonce, the queue is empty")
		return 1
	}
	n := x.nonces[0]
	x.nonces = x.nonces[1:]
	return n
}

// requireEmpty fails when callbacks were recorded that no got line matched.
func (x *runCtx) requireEmpty() error {
	if len(x.recs) == 0 {
		return nil
	}
	var s []string
	for _, r := range x.recs {
		s = append(s, r.render())
	}
	return x.fail("callbacks not matched by a got line: %s", strings.Join(s, "; "))
}

// pop takes the oldest recorded callback, which a got line is about.
func (x *runCtx) pop(wanted string) (rec, error) {
	if len(x.recs) == 0 {
		return rec{}, x.fail("expected callback %q, none recorded", wanted)
	}
	r := x.recs[0]
	x.recs = x.recs[1:]
	return r, nil
}

// OnMessage records a publish and returns the handler result of the case.
func (x *runCtx) OnMessage(m core.Message) error {
	x.recs = append(x.recs, rec{kind: "message", ch: m.Channel, id: m.ID, ack: m.Acknowledged, payload: clone(m.Payload)})
	return x.msgRes
}

// OnRequest records a request, makes the reply the case asks for, and returns
// the handler result of the case.
func (x *runCtx) OnRequest(r core.Request) error {
	x.recs = append(x.recs, rec{kind: "request", ch: r.Channel, id: r.ID, call: r.CallID, deadline: r.DeadlineMs,
		payload: clone(r.Payload)})
	if a := x.reply; a != nil {
		if err := x.c.Reply(r.CallID, a.status, a.payload, x.now); err != nil {
			x.cbFail("the handler's reply for call %d returned %s", r.CallID, nameOf(err))
		}
	}
	return x.reqRes
}

// OnItem records an ITEM or an RITEM and returns the handler result of the case.
func (x *runCtx) OnItem(i core.Item) error {
	k := "item"
	if i.Reply {
		k = "ritem"
	}
	x.recs = append(x.recs, rec{kind: k, ch: i.Channel, call: i.CallID, payload: clone(i.Payload)})
	return x.itemRes
}

// OnResult records the end of a call, of an acknowledged publish or of a ping.
func (x *runCtx) OnResult(c core.Completion) {
	x.recs = append(x.recs, rec{kind: "result", call: c.CallID, ch: c.Channel, status: int(c.Status), payload: clone(c.Payload)})
}

// OnEvent records an event unless the case ignores it.
func (x *runCtx) OnEvent(e core.Event) {
	if !x.ignored[eventNames[e.Code]] {
		x.recs = append(x.recs, rec{kind: "event", ev: e})
	}
}

func clone(b []byte) []byte { return append([]byte{}, b...) }
