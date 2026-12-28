package core

import (
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// T5: in a protected session a SEALED packet is its type, flags and size and nothing else: no channel, kind, seq,
// counter, tag or key byte; the messages inside it come out as the events of any message, with sizes only.
func TestSealedPacketsAreOnlyTheirSize(t *testing.T) {
	ta := &tlog{}
	a, b := okSide(t), okSide(t)
	a.hook, a.mask = ta, trace.AllMask
	g := newSecRig(t, a, b)
	g.start()
	if !g.opened(0) || !g.opened(1) {
		t.Fatal("the protected session did not open")
	}
	payload := make([]byte, 40)
	for i := range payload {
		payload[i] = 0xA5
	}
	_, err := g.c[1].Call(1, 32, 2000, payload, g.now)
	g.must(err)
	g.pump()
	sealed := 0
	for _, e := range ta.events {
		if (e.Code == trace.PktOut || e.Code == trace.PktIn) && e.PType == 3 {
			sealed++
			if e.Size == 0 || e.Channel != 0 || e.Kind != 0 || e.Seq != 0 || e.CallID != 0 || e.ID != 0 || e.Aux != 0 || e.Status != 0 {
				t.Errorf("a SEALED packet shows more than its size: %+v", e)
			}
		}
		if e.Code == trace.In && e.Size != 40 {
			t.Errorf("IN of the request says %d bytes", e.Size)
		}
	}
	if sealed < 4 {
		t.Errorf("only %d SEALED packet events", sealed)
	}
}
