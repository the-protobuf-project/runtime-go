package memory_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

var noConfig = link.Config{}

func contextCanceled() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(bg)
	cancel()
	return ctx, cancel
}

func TestCutAndRestore(t *testing.T) {
	w := memory.NewWire(memory.WithImpairment(memory.Impairment{Seed: 1, Delay: 1, DelayMin: 5e6, DelayMax: 5e6}), memory.WithManualTime())
	defer w.Close()
	a, b := w.A(), w.B()
	up(t, a, b)
	if err := a.Send(bg, []byte{1}); err != nil { // in the air, delayed
		t.Fatal(err)
	}
	w.Cut()
	for _, e := range []*memory.End{a, b} {
		if ev := next(t, e); ev.Kind != transport.Down || !errors.Is(ev.Err, memory.ErrCut) {
			t.Fatalf("after Cut: %+v", ev)
		}
	}
	w.Advance(time.Second)
	if err := a.Send(bg, []byte{2}); err != nil { // lost, silently
		t.Fatal(err)
	}
	w.Restore()
	up(t, a, b)
	none(t, b) // neither unit arrived
	if ab, _ := w.Stats(); ab.In != 2 || ab.Out != 0 {
		t.Fatalf("stats %+v", ab)
	}
}

func TestCloseTakesTheWireDown(t *testing.T) {
	w := memory.NewWire()
	a, b := w.A(), w.B()
	up(t, a, b)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, ok := <-a.Events(); ok {
		t.Fatal("the closed end still has events")
	}
	if err := a.Send(bg, []byte{1}); !errors.Is(err, memory.ErrClosed) {
		t.Fatalf("Send after Close: %v", err)
	}
	if ev := next(t, b); ev.Kind != transport.Down || !errors.Is(ev.Err, memory.ErrPeerClosed) {
		t.Fatalf("peer after Close: %+v", ev)
	}
	if err := b.Send(bg, []byte{1}); err != nil {
		t.Fatalf("Send into a down wire: %v", err)
	}
	w.Restore() // one end is closed: nothing comes up
	none(t, b)
	b.Close()
	if _, ok := <-b.Events(); ok {
		t.Fatal("events of b did not close")
	}
}

func TestCloseWithoutReaderAndWithPendingEvents(t *testing.T) {
	w := memory.NewWire()
	for i := 0; i < 100; i++ {
		_ = w.A().Send(bg, []byte{byte(i)})
	}
	w.Close() // nobody ever called Events on A, and B has 101 events waiting
}

func TestCloseUnblocksTheReader(t *testing.T) {
	w := memory.NewWire()
	a := w.A()
	up(t, a)
	done := make(chan struct{})
	go func() {
		for range a.Events() {
		}
		close(done)
	}()
	time.Sleep(10 * time.Millisecond)
	a.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("the reader is still blocked after Close")
	}
	w.Close()
}
