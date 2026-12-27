package link_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// pair is two links over one memory wire, both open.
type pair struct {
	a, b link.Link
	wire *memory.Wire
}

// ctx returns a context that ends with the test, or after 20 seconds.
func ctx(t testing.TB) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return c
}

// newPair opens two links over a wire and waits for the session. cfg is used for both.
func newPair(t testing.TB, cfg link.Config, opts ...memory.WireOption) *pair {
	t.Helper()
	return newPairCfg(t, cfg, cfg, opts...)
}

func newPairCfg(t testing.TB, ca, cb link.Config, opts ...memory.WireOption) *pair {
	t.Helper()
	w := memory.NewWire(opts...)
	a, err := memory.Connect(context.Background(), w.A(), ca)
	if err != nil {
		t.Fatal(err)
	}
	b, err := memory.Connect(context.Background(), w.B(), cb)
	if err != nil {
		t.Fatal(err)
	}
	p := &pair{a: a, b: b, wire: w}
	checkLeaks(t)
	t.Cleanup(p.close)
	for _, l := range []link.Link{a, b} {
		if err := l.WaitOpen(ctx(t)); err != nil {
			t.Fatalf("session did not open: %v", err)
		}
	}
	return p
}

// leakChecked holds the tests that have a leak check registered.
var leakChecked sync.Map

// checkLeaks registers, once for each test, the check that no goroutine is left.
// The first pair of a test calls it before it registers its own close, so the
// check runs last, after every pair of the test is closed (cleanups run in
// reverse order).
func checkLeaks(t testing.TB) {
	if _, again := leakChecked.LoadOrStore(t, true); again {
		return
	}
	t.Cleanup(func() {
		leakChecked.Delete(t)
		goleak.VerifyNone(t)
	})
}

func (p *pair) close() {
	_ = p.a.Close()
	_ = p.b.Close()
	p.wire.Close()
}

var (
	topic   = link.Topic{ID: 32, Channel: 1}
	acked   = link.Topic{ID: 33, Channel: 2, Acknowledged: true}
	method  = link.Method{ID: 40, Channel: 3}
	method2 = link.Method{ID: 41, Channel: 3}
)

// cfg is a configuration with a table of 40 names: the ids 32..71 are usable.
func cfg(opts ...link.Option) link.Config {
	return link.NewConfig(append([]link.Option{link.WithNames(link.Names{Count: 40}, 0)}, opts...)...)
}
