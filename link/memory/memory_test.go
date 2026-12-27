package memory_test

import (
	"bytes"
	"errors"
	"sync"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func TestPerfectWireDeliversInOrder(t *testing.T) {
	w := memory.NewWire()
	defer w.Close()
	a, b := w.A(), w.B()
	up(t, a, b)
	buf := []byte{1, 2, 3}
	for i := 0; i < 5; i++ {
		buf[0] = byte(i)
		if err := a.Send(bg, buf); err != nil {
			t.Fatal(err)
		}
	}
	buf[1] = 99 // the wire copied the unit: reusing it changes nothing
	for i := 0; i < 5; i++ {
		ev := next(t, b)
		if ev.Kind != transport.Received || !bytes.Equal(ev.Data, []byte{byte(i), 2, 3}) {
			t.Fatalf("event %d is %+v", i, ev)
		}
	}
	if err := b.Send(bg, []byte{9}); err != nil {
		t.Fatal(err)
	}
	if ev := next(t, a); !bytes.Equal(ev.Data, []byte{9}) {
		t.Fatalf("back direction: %+v", ev)
	}
	ab, ba := w.Stats()
	if ab.In != 5 || ab.Out != 5 || ba.In != 1 || ba.Out != 1 {
		t.Fatalf("stats %+v %+v", ab, ba)
	}
}

func TestFactsOfTheWire(t *testing.T) {
	all := transport.Facts{MTU: 244, Boundaries: true, Integrity: true, Ordered: true, Reliable: true}
	cases := []struct {
		name string
		opts []memory.WireOption
		want transport.Facts
	}{
		{"default", nil, all},
		{"unit size", []memory.WireOption{memory.WithFacts(transport.Facts{MTU: 24, Boundaries: true})},
			transport.Facts{MTU: 24, Boundaries: true}},
		{"mild", []memory.WireOption{memory.WithImpairment(memory.Mild(1))},
			transport.Facts{MTU: 244, Boundaries: true}},
		{"drop only", []memory.WireOption{memory.WithImpairment(memory.Impairment{Drop: 0.5})},
			transport.Facts{MTU: 244, Boundaries: true, Integrity: true, Ordered: true}},
		{"corrupt only", []memory.WireOption{memory.WithImpairment(memory.Impairment{Corrupt: 0.5})},
			transport.Facts{MTU: 244, Boundaries: true, Ordered: true, Reliable: true}},
		{"reorder only", []memory.WireOption{memory.WithImpairment(memory.ReorderHeavy(1))},
			transport.Facts{MTU: 244, Boundaries: true, Integrity: true, Reliable: true}},
	}
	for _, c := range cases {
		w := memory.NewWire(c.opts...)
		if got := w.A().Facts(); got != c.want {
			t.Errorf("%s: A facts %+v, want %+v", c.name, got, c.want)
		}
		if w.A().Facts() != w.B().Facts() {
			t.Errorf("%s: the ends state different facts", c.name)
		}
		w.Close()
	}
}

func TestUnitSize(t *testing.T) {
	w := memory.NewWire(memory.WithFacts(transport.Facts{MTU: 30, Boundaries: true}))
	defer w.Close()
	a, b := w.A(), w.B()
	if ev := next(t, a); ev.Kind != transport.Up || ev.Size != 30 {
		t.Fatalf("Up %+v", ev)
	}
	up(t, b)
	if err := a.Send(bg, make([]byte, 31)); !errors.Is(err, memory.ErrUnitTooLarge) {
		t.Fatalf("31 bytes: %v", err)
	}
	if err := a.Send(bg, make([]byte, 30)); err != nil {
		t.Fatal(err)
	}
	next(t, b)
	w.SetUnitSize(20)
	for _, e := range []*memory.End{a, b} {
		if ev := next(t, e); ev.Kind != transport.UnitSize || ev.Size != 20 {
			t.Fatalf("UnitSize %+v", ev)
		}
		if e.Facts().MTU != 20 {
			t.Fatalf("Facts().MTU = %d", e.Facts().MTU)
		}
	}
	if err := b.Send(bg, make([]byte, 21)); !errors.Is(err, memory.ErrUnitTooLarge) {
		t.Fatalf("21 bytes after the change: %v", err)
	}
}

func TestSendHonoursContext(t *testing.T) {
	w := memory.NewWire()
	defer w.Close()
	ctx, cancel := contextCanceled()
	defer cancel()
	if err := w.A().Send(ctx, []byte{1}); !errors.Is(err, ctx.Err()) {
		t.Fatalf("Send with a canceled context: %v", err)
	}
}

func TestRequire(t *testing.T) {
	bad := memory.NewWire(memory.WithImpairment(memory.Mild(1)))
	defer bad.Close()
	_, err := memory.Use(bad.A(), noConfig, memory.WithRequire(transport.Ordered|transport.Reliable))
	var me *transport.MissingError
	if !errors.As(err, &me) || me.Missing != transport.Ordered|transport.Reliable || !errors.Is(err, core.ErrUnsupported) {
		t.Fatalf("Use on a bad wire: %v", err)
	}
	if bad.A().Send(bg, []byte{1}) != nil {
		t.Fatal("Use closed the end it only borrowed")
	}
	_, err = memory.Connect(bg, bad.B(), noConfig, memory.WithRequire(transport.Reliable))
	if !errors.As(err, &me) {
		t.Fatalf("Connect on a bad wire: %v", err)
	}
	if err := bad.B().Send(bg, []byte{1}); !errors.Is(err, memory.ErrClosed) {
		t.Fatalf("Connect left its end open after refusing: %v", err)
	}
}

func TestConcurrentSendersBothWays(t *testing.T) {
	w := memory.NewWire(memory.WithImpairment(memory.Mild(3)))
	defer w.Close()
	a, b := w.A(), w.B()
	var wg sync.WaitGroup
	for _, e := range []*memory.End{a, b} {
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 200; i++ {
					_ = e.Send(bg, []byte{byte(i), 1, 2, 3})
				}
			}()
		}
	}
	wg.Wait()
	ab, ba := w.Stats()
	if ab.In != 800 || ba.In != 800 {
		t.Fatalf("stats %+v %+v", ab, ba)
	}
}
