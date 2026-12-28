package trace_test

import (
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// ev makes an event of the session of caller nonce 0xAA and callee nonce 0xBB, seen from side.
func ev(code trace.Code, side, kind uint8, call uint16) trace.Event {
	e := trace.Event{Code: code, Side: side, Channel: 2, Kind: kind, CallID: call, ID: 33}
	e.MyNonce, e.PeerNonce = 0xAA, 0xBB
	if side == 1 {
		e.MyNonce, e.PeerNonce = 0xBB, 0xAA
	}
	return e
}

func feed(r *trace.Recorder, es ...trace.Event) {
	for i, e := range es {
		e.N = uint32(i + 1)
		r.Trace(e)
	}
}

func callerEvents(call uint16, status uint8) []trace.Event {
	start := ev(trace.Start, 0, 1, call)
	start.Size, start.Aux = 2, 1000
	reply := ev(trace.In, 0, 2, call)
	reply.Size = 7
	done := ev(trace.Done, 0, 1, call)
	done.Status, done.Aux = status, 1
	return []trace.Event{start, ev(trace.FirstOut, 0, 1, call), ev(trace.Acked, 0, 1, call), reply, done}
}

func calleeEvents(call uint16) []trace.Event {
	queued := ev(trace.ReplyQueued, 1, 2, call)
	queued.Size = 7
	in := ev(trace.In, 1, 1, call)
	in.Size = 2
	return []trace.Event{in, ev(trace.HandlerBegin, 1, 1, call), ev(trace.HandlerEnd, 1, 1, call), queued,
		ev(trace.FirstOut, 1, 2, call), ev(trace.Acked, 1, 2, call), ev(trace.Done, 1, 1, call)}
}

func TestRecorderFoldsOneRecordForEachCall(t *testing.T) {
	var seen []trace.Record
	a, b := trace.NewRecorder(0, func(r trace.Record) { seen = append(seen, r) }), trace.NewRecorder(0, nil)
	// two calls interleaved at the caller: the records are told apart by the call id
	es1, es2 := callerEvents(1, 0), callerEvents(2, 14)
	feed(a, es1[0], es2[0], es1[1], es2[1], es1[2], es2[2], es1[3], es1[4], es2[3], es2[4])
	feed(b, calleeEvents(1)...)
	if a.Open() != 0 || len(a.Finished()) != 2 || len(seen) != 2 {
		t.Fatalf("caller: %d open, %d finished, %d seen", a.Open(), len(a.Finished()), len(seen))
	}
	r1, r2 := a.Finished()[0], a.Finished()[1]
	if r1.CallID != 1 || r2.CallID != 2 || len(r1.Moments) != 5 || r1.CallerNonce != 0xAA || r1.CalleeNonce != 0xBB || r1.ID != 33 {
		t.Errorf("records %+v %+v", r1, r2)
	}
	if s, ok := r2.Status(); !ok || s != 14 || r2.Retransmissions() != 1 || r1.RequestBytes() != 2 || r1.ReplyBytes() != 7 {
		t.Errorf("status %d retx %d request %d reply %d", s, r2.Retransmissions(), r1.RequestBytes(), r1.ReplyBytes())
	}
	rb := b.Finished()
	if len(rb) != 1 || rb[0].Side != 1 || rb[0].CallerNonce != 0xAA || rb[0].CalleeNonce != 0xBB || !rb[0].Ended() || rb[0].ReplyBytes() != 7 {
		t.Fatalf("callee: %+v", rb)
	}
	if rb[0].Key() != r1.Key() {
		t.Errorf("the key differs: %+v and %+v", rb[0].Key(), r1.Key())
	}
}

// The CANCEL that follows a cancelled call has no record of its own, and a call that is cancelled ends at its DONE.
func TestRecorderIgnoresTheCancelThatFollows(t *testing.T) {
	r := trace.NewRecorder(0, nil)
	done := ev(trace.Done, 0, 1, 1)
	done.Status = 1
	feed(r, ev(trace.Start, 0, 1, 1), ev(trace.FirstOut, 0, 1, 1), done, ev(trace.FirstOut, 0, 3, 1), ev(trace.Acked, 0, 3, 1))
	got := r.Finished()
	if len(got) != 1 || len(got[0].Moments) != 3 || r.Open() != 0 {
		t.Fatalf("%+v open %d", got, r.Open())
	}
}

func publish(code trace.Code, side uint8, ack uint8, seq uint8) trace.Event {
	e := ev(code, side, 0, 0)
	e.Channel, e.AckReq, e.Seq = 1, ack, seq
	return e
}

func TestRecorderPublishes(t *testing.T) {
	tx, rx := trace.NewRecorder(0, nil), trace.NewRecorder(0, nil)
	feed(tx, publish(trace.Start, 0, 1, 0), publish(trace.FirstOut, 0, 1, 5), publish(trace.Acked, 0, 1, 5), publish(trace.Done, 0, 1, 0))
	feed(rx, publish(trace.In, 1, 1, 5), publish(trace.HandlerBegin, 1, 1, 0), publish(trace.HandlerEnd, 1, 1, 0))
	s, r := tx.Finished(), rx.Finished()
	if len(s) != 1 || len(r) != 1 || s[0].Kind != trace.KindPublish || s[0].Key() != r[0].Key() || !s[0].Ended() || !r[0].Ended() {
		t.Fatalf("sender %+v receiver %+v", s, r)
	}
}

// A best-effort publish that was queued when the session was lost has no DONE: it ends as Lost.
func TestRecorderSessionLossEndsQueuedPublishes(t *testing.T) {
	r := trace.NewRecorder(0, nil)
	feed(r, publish(trace.Start, 0, 0, 0), publish(trace.Start, 0, 0, 0), ev(trace.SessionLost, 0, 0, 0))
	got := r.Finished()
	if len(got) != 2 || !got[0].Lost || got[0].Ended() || r.Open() != 0 {
		t.Fatalf("%+v open %d", got, r.Open())
	}
}

func TestRecorderKeepsTheNewest(t *testing.T) {
	r := trace.NewRecorder(3, nil)
	for i := uint16(1); i <= 5; i++ {
		feed(r, callerEvents(i, 0)...)
	}
	got := r.Finished()
	if len(got) != 3 || got[0].CallID != 3 || got[2].CallID != 5 {
		t.Fatalf("%+v", got)
	}
}

func TestJoinPairsByKeyAndReportsWhatItCannotPair(t *testing.T) {
	a, b := trace.NewRecorder(0, nil), trace.NewRecorder(0, nil)
	for _, id := range []uint16{1, 2, 3} {
		feed(a, callerEvents(id, 0)...)
	}
	feed(b, calleeEvents(2)...) // the REQUEST of 1 and 3 never arrived
	feed(b, calleeEvents(9)...) // a call of a caller that this log does not have
	js := trace.Join(a.Finished(), b.Finished())
	var matched, issuerOnly, serverOnly int
	for _, j := range js {
		switch {
		case j.Matched():
			matched++
			if j.Key.CallID != 2 || j.Issuer.Side != 0 || j.Server.Side != 1 {
				t.Errorf("bad pair %+v", j)
			}
		case j.Issuer != nil:
			issuerOnly++
		default:
			serverOnly++
		}
	}
	if matched != 1 || issuerOnly != 2 || serverOnly != 1 {
		t.Fatalf("matched %d, issuer only %d, server only %d", matched, issuerOnly, serverOnly)
	}
}

// A key can come twice (a call id is used again after its call ends): the records are paired in the order they started.
func TestJoinPairsARepeatedKeyInOrder(t *testing.T) {
	a, b := trace.NewRecorder(0, nil), trace.NewRecorder(0, nil)
	feed(a, callerEvents(1, 0)...)
	feed(a, callerEvents(1, 4)...)
	feed(b, calleeEvents(1)...)
	feed(b, calleeEvents(1)...)
	js := trace.Join(a.Finished(), b.Finished())
	if len(js) != 2 || !js[0].Matched() || !js[1].Matched() {
		t.Fatalf("%+v", js)
	}
	if s, _ := js[1].Issuer.Status(); s != 4 {
		t.Errorf("the second pair is not the second call: status %d", s)
	}
}
