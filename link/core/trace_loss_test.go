package core

import (
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// lossyConfig has a short ack timeout so that a scenario with loss is quick.
func lossyConfig(retries int) Config {
	cfg := defaultConfig()
	cfg.AckTimeoutMs, cfg.Retries = 100, retries
	return cfg
}

// The first packet of the REQUEST is lost and the retransmission gets through: RETX(1) before ACKED.
func TestOneRetransmission(t *testing.T) {
	p, ta, _ := scenario(t, trace.DefaultMask, lossyConfig(3))
	sent := 0
	p.drop = func(from byte, _ []byte) bool { sent++; return from == 'a' && sent == 1 }
	id, err := p.a.Call(chCall, methodID, 5000, body, p.now)
	p.must(err)
	p.pump()
	p.advance(101)
	p.must(p.b.Reply(id, 0, body, p.now))
	p.pump()
	same(t, "A", ta.lines(), []string{
		"START s0 ch2 k1 c1 q0 st0 sz2 aux5000",
		"FIRST_OUT s0 ch2 k1 c1 q0 st0 sz7 aux0",
		"RETX s0 ch2 k1 c1 q0 st0 sz7 aux1",
		"ACKED s0 ch2 k1 c1 q0 st0 sz0 aux0",
		"IN s0 ch2 k2 c1 q0 st0 sz2 aux0",
		"DONE s0 ch2 k1 c1 q0 st0 sz0 aux1",
	})
}

// T4, the advisor's vector: every packet is lost, the retries are used up: RETX, then DONE(UNAVAILABLE),
// then SESSION_LOST with the nonces of the session that ended, and no gap in the numbers of the events.
func TestRetransmissionThenSessionLoss(t *testing.T) {
	p, ta, tb := scenario(t, trace.DefaultMask, lossyConfig(1))
	p.drop = func(from byte, _ []byte) bool { return from == 'a' }
	_, err := p.a.Call(chCall, methodID, 60000, body, p.now)
	p.must(err)
	p.pump()
	for range 4 {
		p.advance(200)
	}
	same(t, "A", ta.lines(), []string{
		"START s0 ch2 k1 c1 q0 st0 sz2 aux60000",
		"FIRST_OUT s0 ch2 k1 c1 q0 st0 sz8 aux0",
		"RETX s0 ch2 k1 c1 q0 st0 sz8 aux1",
		"DONE s0 ch2 k1 c1 q0 st14 sz0 aux1",
		"SESSION_LOST s0 ch0 k0 c0 q0 st0 sz0 aux1",
	})
	lost, first := ta.events[4], ta.events[0]
	if lost.MyNonce != first.MyNonce || lost.PeerNonce != first.PeerNonce || lost.MyNonce != 0x1111 {
		t.Errorf("SESSION_LOST carries %x/%x, the lost session was %x/%x", lost.MyNonce, lost.PeerNonce, first.MyNonce, first.PeerNonce)
	}
	for i, e := range ta.events {
		if e.N != ta.events[0].N+uint32(i) {
			t.Errorf("event %d is number %d: a gap or a repeat", i, e.N)
		}
	}
	if len(tb.events) != 0 {
		t.Errorf("B saw %v, nothing reached it", tb.codes())
	}
}

// Both ends of a lost session: the callee's served call ends UNAVAILABLE before SESSION_LOST.
func TestSessionLossEndsTheServedCall(t *testing.T) {
	p, _, tb := scenario(t, trace.DefaultMask, defaultConfig())
	_, err := p.a.Call(chCall, methodID, 60000, body, p.now)
	p.must(err)
	p.pump()
	p.must(p.b.TransportDown(p.now))
	same(t, "B", tb.lines(), []string{
		"IN s1 ch2 k1 c1 q0 st0 sz2 aux0",
		"HANDLER_BEGIN s1 ch2 k1 c1 q0 st0 sz0 aux0",
		"HANDLER_END s1 ch2 k1 c1 q0 st0 sz0 aux0",
		"DONE s1 ch2 k1 c1 q0 st14 sz0 aux0",
		"SESSION_LOST s0 ch0 k0 c0 q0 st0 sz0 aux4",
	})
}
