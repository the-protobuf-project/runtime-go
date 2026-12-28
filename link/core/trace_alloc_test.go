package core

import (
	"bytes"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// empty is a hook that does nothing, with a counter.
type empty struct{ n int }

func (e *empty) Trace(trace.Event) { e.n++ }

// newTracedWired is newWired with a hook on both cores.
func newTracedWired(t testing.TB, facts Facts, hook trace.Tracer, mask trace.Mask) *wired {
	t.Helper()
	w := &wired{buf: make([]byte, 70000)}
	la, lb := &nop{}, &nop{}
	cfg := defaultConfig()
	cfg.Trace, cfg.TraceMask = hook, mask
	var err error
	if w.a, err = New(cfg, facts, func() uint32 { return 1 }, la); err != nil {
		t.Fatal(err)
	}
	if w.b, err = New(cfg, facts, func() uint32 { return 2 }, lb); err != nil {
		t.Fatal(err)
	}
	la.c, lb.c = w.a, w.b
	_ = w.a.TransportUp(0x1111, 0)
	_ = w.b.TransportUp(0x2222, 0)
	w.pump(t)
	if w.a.State() != StateOpen || w.b.State() != StateOpen {
		t.Fatal("not open")
	}
	return w
}

// T2: a hook that does nothing costs the engine no allocation: the same messages allocate as many times with every
// group on as with no hook (zero over a datagram binding, the CRC of the wire layer aside).
func TestAnEmptyHookAddsNoAllocation(t *testing.T) {
	for name, facts := range map[string]Facts{
		"datagram": defaultFacts(),
		"stream":   {MTU: 244, Boundaries: false, Integrity: true, Ordered: true, Reliable: true},
		"crc":      {MTU: 244, Boundaries: true, Integrity: false, Ordered: false, Reliable: false},
	} {
		off, h := newWired(t, facts), &empty{}
		on := newTracedWired(t, facts, h, trace.AllMask)
		payload := make([]byte, 600)
		for what, send := range map[string]func(w *wired){
			"best effort":  func(w *wired) { _ = w.a.Publish(1, 32, false, payload, w.now) },
			"acknowledged": func(w *wired) { _ = w.a.Publish(1, 32, true, payload, w.now) },
			"call":         func(w *wired) { _, _ = w.a.Call(1, 32, 5000, payload, w.now) },
		} {
			base := testing.AllocsPerRun(50, func() { send(off); off.pump(t) })
			with := testing.AllocsPerRun(50, func() { send(on); on.pump(t) })
			if with != base || (name != "crc" && with != 0) {
				t.Errorf("%s, %s: %v allocations per message with a hook, %v without", name, what, with, base)
			}
		}
		if h.n == 0 {
			t.Errorf("%s: the hook never ran", name)
		}
	}
}

// workload is a run with loss, retransmission, a cancel, a deadline and a stream; it returns every unit that
// either core handed out, in order.
func workload(t *testing.T, hook trace.Tracer, mask trace.Mask) [][]byte {
	t.Helper()
	cfg := lossyConfig(4)
	cfg.Trace, cfg.TraceMask = hook, mask
	p := newPair(t, cfg, defaultFacts())
	var units [][]byte
	n := 0
	p.open()
	p.drop = func(from byte, u []byte) bool {
		units = append(units, append([]byte{from}, u...))
		n++
		return n%5 == 0
	}
	p.rb.onReq = func(r Request) error { return p.b.Reply(r.CallID, 0, r.Payload, p.now) }
	for i := range 8 {
		_ = p.a.Publish(chPub, methodID, i%2 == 0, make([]byte, 100*i), p.now)
		id, _ := p.a.Call(chCall, methodID, 700, make([]byte, 50*i), p.now)
		p.pump()
		if i == 3 {
			_ = p.a.Cancel(id, p.now)
		}
		p.advance(130)
	}
	p.advance(2000)
	return units
}

// Tracing off gives the same packets, byte for byte, as tracing on with every group: a hook only watches.
func TestTracingDoesNotChangeThePackets(t *testing.T) {
	off := workload(t, nil, 0)
	h := &empty{}
	on := workload(t, h, trace.AllMask)
	if len(off) < 50 || h.n < 100 {
		t.Fatalf("the workload is too small: %d units, %d events", len(off), h.n)
	}
	if len(off) != len(on) {
		t.Fatalf("%d units without a hook, %d with", len(off), len(on))
	}
	for i := range off {
		if !bytes.Equal(off[i], on[i]) {
			t.Fatalf("unit %d differs:\n %x\n %x", i, off[i], on[i])
		}
	}
}
