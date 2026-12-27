package core

import "testing"

// HasCredit follows the limit of the request stream: it is false when the sender
// has used its credit, true again after a grant, and false for a call that is not open.
func TestHasCreditFollowsTheLimit(t *testing.T) {
	cfg := defaultConfig()
	cfg.StreamWindow = 2
	p := newPair(t, cfg, defaultFacts())
	p.open()
	id := streamCall(p)
	if !p.a.HasCredit(Caller, id) || p.b.HasCredit(Callee, id+1) {
		t.Fatal("a fresh stream has credit, an unknown call has none")
	}
	for i := range 2 {
		p.must(p.a.Item(id, []byte{byte(i)}, p.now))
		p.pump()
	}
	if p.a.HasCredit(Caller, id) {
		t.Fatal("two items of a window of 2 were sent: no credit")
	}
	p.must(p.b.Consume(Callee, id, 1, p.now))
	p.pump()
	if !p.a.HasCredit(Caller, id) {
		t.Fatal("the grant came: credit")
	}
	if p.a.HasCredit(Callee, id) {
		t.Fatal("the call is not served at a")
	}
}
