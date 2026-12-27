package memory_test

import (
	"context"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

var bg = context.Background()

// next returns the next event of the end, or fails the test after a second.
func next(t *testing.T, e *memory.End) transport.Event {
	t.Helper()
	select {
	case ev, ok := <-e.Events():
		if !ok {
			t.Fatal("events channel closed")
		}
		return ev
	case <-time.After(time.Second):
		t.Fatal("no event within a second")
	}
	return transport.Event{}
}

// none fails the test when an event is waiting at the end.
func none(t *testing.T, e *memory.End) {
	t.Helper()
	select {
	case ev := <-e.Events():
		t.Fatalf("unexpected event %+v", ev)
	case <-time.After(20 * time.Millisecond):
	}
}

// up reads the Up event of each end, so that a test starts at the units.
func up(t *testing.T, ends ...*memory.End) {
	t.Helper()
	for _, e := range ends {
		if ev := next(t, e); ev.Kind != transport.Up {
			t.Fatalf("first event is %+v, want Up", ev)
		}
	}
}

// drain reads the units that arrived at e after a flush: it stops when none waits.
func drain(e *memory.End) [][]byte {
	var got [][]byte
	for {
		select {
		case ev, ok := <-e.Events():
			if !ok {
				return got
			}
			if ev.Kind == transport.Received {
				got = append(got, ev.Data)
			}
		case <-time.After(20 * time.Millisecond):
			return got
		}
	}
}
