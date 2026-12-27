package core

import (
	"math/rand"
	"testing"
)

// nop is a listener that does nothing and allocates nothing.
type nop struct{ c *Core }

func (nop) OnMessage(Message) error { return nil }
func (n nop) OnRequest(r Request) error {
	return n.c.Reply(r.CallID, 0, r.Payload, 0)
}
func (nop) OnItem(Item) error   { return nil }
func (nop) OnResult(Completion) {}
func (nop) OnEvent(Event)       {}

type wired struct {
	a, b *Core
	buf  []byte
	now  uint64
}

func (w *wired) pump(t testing.TB) {
	for i := 0; i < 1000; i++ {
		moved := false
		for _, s := range [2][2]*Core{{w.a, w.b}, {w.b, w.a}} {
			n, err := s[0].PollSend(w.buf, w.now)
			if err != nil {
				t.Fatal(err)
			}
			if n > 0 {
				moved = true
				if err := s[1].Receive(w.buf[:n], w.now); err != nil {
					t.Fatal(err)
				}
			}
		}
		if !moved {
			return
		}
	}
	t.Fatal("pump does not end")
}

func newWired(t testing.TB, facts Facts) *wired {
	w := &wired{buf: make([]byte, 70000)}
	la, lb := &nop{}, &nop{}
	var err error
	if w.a, err = New(defaultConfig(), facts, func() uint32 { return 1 }, la); err != nil {
		t.Fatal(err)
	}
	if w.b, err = New(defaultConfig(), facts, func() uint32 { return 2 }, lb); err != nil {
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

func TestNoAllocationPerMessage(t *testing.T) {
	for name, facts := range map[string]Facts{
		"datagram": defaultFacts(),
		"stream":   {MTU: 244, Boundaries: false, Integrity: true, Ordered: true, Reliable: true},
		"crc":      {MTU: 244, Boundaries: true, Integrity: false, Ordered: false, Reliable: false},
	} {
		w := newWired(t, facts)
		payload := make([]byte, 600) // fragmented in two or three packets
		for what, send := range map[string]func(){
			"best effort":  func() { _ = w.a.Publish(1, 32, false, payload, w.now) },
			"acknowledged": func() { _ = w.a.Publish(1, 32, true, payload, w.now) },
			"call":         func() { _, _ = w.a.Call(1, 32, 5000, payload, w.now) },
		} {
			n := testing.AllocsPerRun(50, func() { send(); w.pump(t) })
			// wire.CRC32 takes its prefix by value and hash/crc32 lets it escape: one
			// allocation for each CRC computed, a unit of the wire layer, not of the core.
			if limit := map[bool]float64{false: 0, true: 20}[name == "crc"]; n > limit {
				t.Errorf("%s, %s: %v allocations per message", name, what, n)
			}
		}
	}
}

// TestGarbageNeverPanics feeds random and mutated units to every binding.
func TestGarbageNeverPanics(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	for _, facts := range []Facts{defaultFacts(), {MTU: 244, Integrity: false, Ordered: false, Boundaries: true},
		{MTU: 244, Boundaries: false, Integrity: true, Ordered: true, Reliable: true}} {
		w := newWired(t, facts)
		seen := [][]byte{}
		_ = w.a.Publish(1, 32, true, make([]byte, 300), 0)
		for i := 0; i < 40; i++ {
			for _, c := range []*Core{w.a, w.b} {
				if n, _ := c.PollSend(w.buf, w.now); n > 0 {
					seen = append(seen, append([]byte(nil), w.buf[:n]...))
				}
			}
		}
		for i := 0; i < 20000; i++ {
			var u []byte
			if len(seen) > 0 && rnd.Intn(2) == 0 {
				u = append([]byte(nil), seen[rnd.Intn(len(seen))]...)
				for k := rnd.Intn(4); k > 0 && len(u) > 0; k-- {
					u[rnd.Intn(len(u))] = byte(rnd.Intn(256))
				}
			} else {
				u = make([]byte, rnd.Intn(300))
				rnd.Read(u)
			}
			w.now += uint64(rnd.Intn(500))
			_ = w.b.Receive(u, w.now)
			_, _ = w.b.PollSend(w.buf, w.now)
			_ = w.b.Tick(w.now)
		}
	}
}
