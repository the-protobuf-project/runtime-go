package core

import (
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// streamRun is a client stream with three items, an END, one RITEM and the REPLY, on a stream window of 4.
func streamRun(t *testing.T, mask trace.Mask) (*tlog, *tlog) {
	t.Helper()
	p, ta, tb := scenario(t, mask, defaultConfig())
	id, err := p.a.Call(chCall, methodID, 5000, nil, p.now)
	p.must(err)
	p.pump()
	for range 3 {
		p.must(p.a.Item(id, []byte{1, 2, 3}, p.now))
		p.pump()
	}
	p.must(p.b.Consume(Callee, id, 3, p.now)) // half of the window is consumed: a GRANT goes back
	p.pump()
	p.must(p.a.End(id, p.now))
	p.pump()
	p.must(p.b.RItem(id, []byte{9}, p.now))
	p.pump()
	p.must(p.a.Consume(Caller, id, 1, p.now))
	p.pump()
	p.must(p.b.Reply(id, 0, nil, p.now))
	p.pump()
	return ta, tb
}

// The items have a mask bit of their own: with it, every ITEM, END, RITEM and GRANT is START, FIRST_OUT, ACKED
// and DONE at its sender, and IN with the handler at its receiver; the call's events are those of a unary call.
func TestStreamEvents(t *testing.T) {
	ta, tb := streamRun(t, trace.Calls|trace.Items)
	same(t, "A", ta.lines(), []string{
		"START s0 ch2 k1 c1 q0 st0 sz0 aux5000",
		"FIRST_OUT s0 ch2 k1 c1 q0 st0 sz5 aux0",
		"ACKED s0 ch2 k1 c1 q0 st0 sz0 aux0",
		"START s0 ch2 k4 c1 q0 st0 sz3 aux0",
		"FIRST_OUT s0 ch2 k4 c1 q1 st0 sz5 aux0",
		"ACKED s0 ch2 k4 c1 q1 st0 sz0 aux0",
		"DONE s0 ch2 k4 c1 q1 st0 sz0 aux0",
		"START s0 ch2 k4 c1 q0 st0 sz3 aux0",
		"FIRST_OUT s0 ch2 k4 c1 q2 st0 sz5 aux0",
		"ACKED s0 ch2 k4 c1 q2 st0 sz0 aux0",
		"DONE s0 ch2 k4 c1 q2 st0 sz0 aux0",
		"START s0 ch2 k4 c1 q0 st0 sz3 aux0",
		"FIRST_OUT s0 ch2 k4 c1 q3 st0 sz5 aux0",
		"ACKED s0 ch2 k4 c1 q3 st0 sz0 aux0",
		"DONE s0 ch2 k4 c1 q3 st0 sz0 aux0",
		"IN s0 ch2 k7 c1 q0 st0 sz0 aux0",
		"START s0 ch2 k5 c1 q0 st0 sz0 aux0",
		"FIRST_OUT s0 ch2 k5 c1 q4 st0 sz2 aux0",
		"ACKED s0 ch2 k5 c1 q4 st0 sz0 aux0",
		"DONE s0 ch2 k5 c1 q4 st0 sz0 aux0",
		"IN s0 ch2 k6 c1 q1 st0 sz1 aux0",
		"HANDLER_BEGIN s0 ch2 k6 c1 q0 st0 sz0 aux0",
		"HANDLER_END s0 ch2 k6 c1 q0 st0 sz0 aux0",
		"IN s0 ch2 k2 c1 q2 st0 sz0 aux0",
		"DONE s0 ch2 k1 c1 q0 st0 sz0 aux0",
	})
	same(t, "B", tb.lines(), []string{
		"IN s1 ch2 k1 c1 q0 st0 sz0 aux0",
		"HANDLER_BEGIN s1 ch2 k1 c1 q0 st0 sz0 aux0",
		"HANDLER_END s1 ch2 k1 c1 q0 st0 sz0 aux0",
		"IN s1 ch2 k4 c1 q1 st0 sz3 aux0",
		"HANDLER_BEGIN s1 ch2 k4 c1 q0 st0 sz0 aux0",
		"HANDLER_END s1 ch2 k4 c1 q0 st0 sz0 aux0",
		"IN s1 ch2 k4 c1 q2 st0 sz3 aux0",
		"HANDLER_BEGIN s1 ch2 k4 c1 q0 st0 sz0 aux0",
		"HANDLER_END s1 ch2 k4 c1 q0 st0 sz0 aux0",
		"IN s1 ch2 k4 c1 q3 st0 sz3 aux0",
		"HANDLER_BEGIN s1 ch2 k4 c1 q0 st0 sz0 aux0",
		"HANDLER_END s1 ch2 k4 c1 q0 st0 sz0 aux0",
		"START s1 ch2 k7 c1 q0 st0 sz0 aux0",
		"FIRST_OUT s1 ch2 k7 c1 q0 st0 sz3 aux0",
		"ACKED s1 ch2 k7 c1 q0 st0 sz0 aux0",
		"DONE s1 ch2 k7 c1 q0 st0 sz0 aux0",
		"IN s1 ch2 k5 c1 q4 st0 sz0 aux0",
		"START s1 ch2 k6 c1 q0 st0 sz1 aux0",
		"FIRST_OUT s1 ch2 k6 c1 q1 st0 sz3 aux0",
		"ACKED s1 ch2 k6 c1 q1 st0 sz0 aux0",
		"DONE s1 ch2 k6 c1 q1 st0 sz0 aux0",
		"REPLY_QUEUED s1 ch2 k2 c1 q0 st0 sz0 aux0",
		"FIRST_OUT s1 ch2 k2 c1 q2 st0 sz3 aux0",
		"ACKED s1 ch2 k2 c1 q2 st0 sz0 aux0",
		"DONE s1 ch2 k1 c1 q0 st0 sz0 aux0",
	})
}

// Without the bit of the items the same run gives the events of the call only, with no gap in the numbers.
func TestItemsAreOffByDefault(t *testing.T) {
	ta, tb := streamRun(t, trace.DefaultMask)
	same(t, "A", ta.codes(), []string{"START", "FIRST_OUT", "ACKED", "IN", "DONE"})
	same(t, "B", tb.codes(), []string{"IN", "HANDLER_BEGIN", "HANDLER_END", "REPLY_QUEUED", "FIRST_OUT", "ACKED", "DONE"})
	for _, l := range []*tlog{ta, tb} {
		for i, e := range l.events {
			if e.N != l.events[0].N+uint32(i) {
				t.Errorf("event %d is number %d: a gap", i, e.N)
			}
		}
	}
}
