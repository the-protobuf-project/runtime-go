package linktelemetry

import (
	"fmt"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/telemetry"
	"github.com/the-protobuf-project/runtime-go/telemetry/recorder"
)

// ev makes an event of the session of caller nonce 0xAA and callee nonce 0xBB, seen from side, at us microseconds.
func ev(code trace.Code, side, kind uint8, us int64) trace.Event {
	e := trace.Event{Code: code, Side: side, Channel: 2, Kind: kind, CallID: 7, ID: 33, AtNs: 1_000_000 + us*1000}
	e.MyNonce, e.PeerNonce = 0xAA, 0xBB
	if side == 1 {
		e.MyNonce, e.PeerNonce = 0xBB, 0xAA
	}
	return e
}

// feed runs the events through a worker-less adapter, as the worker would.
func feed(a *Adapter, es ...trace.Event) {
	for _, e := range es {
		a.handle(e)
	}
}

func names(id uint16) string {
	if id == 33 {
		return "acme.thermo.v1.Thermometer/ConfigureReporting"
	}
	return ""
}

func TestACallIsTwoSpansWithOneKey(t *testing.T) {
	rec := recorder.New()
	a := newAdapter(rec.Signals(), "udp", names)
	start, done := ev(trace.Start, 0, 1, 0), ev(trace.Done, 0, 1, 900)
	start.Size, done.Aux = 12, 1
	reply := ev(trace.In, 0, 2, 800)
	reply.Size = 5
	feed(a, start, ev(trace.FirstOut, 0, 1, 10), ev(trace.Retx, 0, 1, 300), ev(trace.Acked, 0, 1, 400), reply, done)
	in := ev(trace.In, 1, 1, 100)
	in.Size = 12
	queued, calleeDone := ev(trace.ReplyQueued, 1, 2, 600), ev(trace.Done, 1, 1, 850)
	queued.Size = 5
	feed(a, in, ev(trace.HandlerBegin, 1, 1, 150), ev(trace.HandlerEnd, 1, 1, 590), queued, ev(trace.FirstOut, 1, 2, 610),
		ev(trace.Acked, 1, 2, 700), calleeDone)

	c, s := rec.Span("link.call"), rec.Span("link.serve")
	if c == nil || s == nil || c.Kind != telemetry.SpanKindClient || s.Kind != telemetry.SpanKindServer {
		t.Fatalf("spans %v", rec.Spans())
	}
	if c.Attr("link.call.key") != "aa/7" || c.Attr("link.call.key") != s.Attr("link.call.key") {
		t.Errorf("keys %v and %v", c.Attr("link.call.key"), s.Attr("link.call.key"))
	}
	wantC := []string{"first_out", "retx", "acked", "reply_in", "done"}
	wantS := []string{"handler_begin", "handler_end", "reply_queued", "reply_first_out", "reply_acked", "done"}
	if fmt.Sprint(c.Events()) != fmt.Sprint(wantC) || fmt.Sprint(s.Events()) != fmt.Sprint(wantS) {
		t.Errorf("events %v and %v", c.Events(), s.Events())
	}
	// the span starts at the time of its START event; the real time of each moment is an attribute
	if want := a.wall(1_000_000); !c.Start.Equal(want) || !s.Start.Equal(a.wall(1_100_000)) {
		t.Errorf("start %v, want %v", c.Start, want)
	}
	for k, v := range map[string]any{"link.t.first_out_us": int64(10), "link.t.acked_us": int64(400), "link.t.done_us": int64(900),
		"link.retransmits": 1, "link.request.bytes": 12, "link.reply.bytes": 5, "link.status": "OK", "outcome": "ok",
		"rpc.system": "tpp.link", "rpc.service": "acme.thermo.v1.Thermometer", "rpc.method": "ConfigureReporting",
		"link.session": "aa/bb", "link.transport": "udp", "link.channel": 2} {
		if c.Attr(k) != v {
			t.Errorf("client %s = %v (%T), want %v", k, c.Attr(k), c.Attr(k), v)
		}
	}
	if s.Attr("link.session") != "bb/aa" || s.Attr("link.t.handler_end_us") != int64(490) || !c.Ended() || !s.Ended() || rec.Sum("runtime.operation.count") != 2 {
		t.Errorf("server %v %v", s.Attr("link.session"), s.Attr("link.t.handler_end_us"))
	}
}

func TestStatusMapsToTheOutcomeOfTheTable(t *testing.T) {
	for status, want := range map[uint8]string{0: "ok", 1: "cancelled", 3: "invalid", 4: "timeout", 5: "not_found", 6: "conflict",
		12: "unsupported", 14: "closed", 2: "error", 13: "error"} {
		rec := recorder.New()
		a := newAdapter(rec.Signals(), "mem", nil)
		done := ev(trace.Done, 0, 1, 5)
		done.Status = status
		feed(a, ev(trace.Start, 0, 1, 0), done)
		if got := rec.Span("link.call").Attr("outcome"); got != want {
			t.Errorf("status %d: outcome %v, want %s", status, got, want)
		}
	}
	rec := recorder.New()
	feed(newAdapter(rec.Signals(), "mem", nil), ev(trace.Start, 0, 1, 0))
	if got := rec.Span("link.call").Attr("rpc.method"); got != "id:33" {
		t.Errorf("an id the table does not know is %v", got)
	}
}

func TestSessionLostAndCloseFinishWhatIsOpen(t *testing.T) {
	rec := recorder.New()
	a := newAdapter(rec.Signals(), "mem", nil)
	feed(a, ev(trace.In, 1, 1, 0)) // the callee of a call that never ends
	pub := ev(trace.Start, 0, 0, 0)
	pub.AckReq, pub.CallID, pub.Channel = 1, 0, 1
	feed(a, pub)
	lost := ev(trace.SessionLost, 0, 0, 10)
	lost.MyNonce, lost.PeerNonce = 0xCC, 0xDD
	feed(a, lost) // another session: nothing ends
	if rec.Span("link.serve").Ended() || rec.Span("link.publish").Ended() {
		t.Fatal("a loss of another session ended an operation")
	}
	lost.MyNonce, lost.PeerNonce = 0xBB, 0xAA
	feed(a, lost) // the session of the callee's operation
	if !rec.Span("link.serve").Ended() || rec.Span("link.serve").Attr("outcome") != "closed" || rec.Span("link.publish").Ended() {
		t.Fatalf("serve %v publish ended %v", rec.Span("link.serve").Attr("outcome"), rec.Span("link.publish").Ended())
	}
	go a.run()
	a.Close()
	a.Close() // twice is fine
	if !rec.Span("link.publish").Ended() || rec.Span("link.publish").Attr("outcome") != "closed" {
		t.Fatal("Close left an operation open")
	}
}

// T9: a worker that is not running does not stop the hook: it drops, and counts.
func TestATraceNeverBlocksAndCountsWhatItDrops(t *testing.T) {
	rec := recorder.New()
	a := newAdapter(rec.Signals(), "mem", nil) // no worker yet
	finished := make(chan struct{})
	go func() {
		for i := 0; i < QueueSize+25; i++ {
			a.Trace(ev(trace.Start, 0, 1, int64(i)))
		}
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("Trace blocked")
	}
	if a.Dropped() != 25 {
		t.Fatalf("dropped %d, want 25", a.Dropped())
	}
	go a.run()
	a.Close()
	if got := rec.Measurements("link.trace.dropped"); len(got) == 0 || got[len(got)-1].Value != 25 {
		t.Errorf("the gauge says %v", got)
	}
	a.Trace(ev(trace.Start, 0, 1, 0)) // after Close: ignored, no panic
}
