package linktelemetry

import (
	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/telemetry"
)

// op is an operation of the worker and what it knows about it.
type op struct {
	o        *telemetry.Operation
	at       int64 // the stamp of its start
	retx     int
	req, rep uint32
	session  [2]uint32 // my and the peer's nonce at this end
}

// callKey names a call at this end: the end that issued it, the caller's nonce, its id.
type callKey struct {
	side   uint8
	caller uint32
	callID uint16
}

// pubKey names the queue of the publishes of one end on one channel and space.
type pubKey struct {
	side    uint8
	sender  uint32
	channel uint8
	acked   bool
}

// table holds the open operations of the worker. Only the worker uses it.
type table struct {
	calls map[callKey]*op
	pubs  map[pubKey][]*op
}

func newTable() *table { return &table{calls: map[callKey]*op{}, pubs: map[pubKey][]*op{}} }

func callerOf(e trace.Event) uint32 {
	if e.Side == 1 {
		return e.PeerNonce
	}
	return e.MyNonce
}

func callKeyOf(e trace.Event) callKey { return callKey{e.Side, callerOf(e), e.CallID} }

func pubKeyOf(e trace.Event) pubKey {
	return pubKey{e.Side, callerOf(e), e.Channel, e.AckReq == 1}
}

// closeAll finishes every operation that is open with outcome.
func (t *table) closeAll(outcome telemetry.Outcome) {
	for k, o := range t.calls {
		o.o.Finish(outcome)
		delete(t.calls, k)
	}
	for k, q := range t.pubs {
		for _, o := range q {
			o.o.Finish(outcome)
		}
		delete(t.pubs, k)
	}
}

// lost finishes the operations of the session (my, peer) as closed: the ends of
// a session that was lost have no more moments.
func (t *table) lost(my, peer uint32) {
	for k, o := range t.calls {
		if o.session == [2]uint32{my, peer} {
			o.o.Finish(telemetry.OutcomeClosed)
			delete(t.calls, k)
		}
	}
	for k, q := range t.pubs {
		kept := q[:0]
		for _, o := range q {
			if o.session == [2]uint32{my, peer} {
				o.o.Finish(telemetry.OutcomeClosed)
				continue
			}
			kept = append(kept, o)
		}
		if len(kept) == 0 {
			delete(t.pubs, k)
		} else {
			t.pubs[k] = kept
		}
	}
}
