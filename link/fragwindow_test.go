package link_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/internal/soak"
	"github.com/the-protobuf-project/runtime-go/link/memory"
)

// defaultWindow is the fragment window that Config.FragWindow 0 stands for.
const defaultWindow = 8

// busyOnAHarshWire sends acknowledged publishes of three fragments on four
// channels over the harsh wire with the fragment window w, and returns how many
// messages the two sides refused BUSY.
// With a window of more than one, a message may also end RESOURCE_EXHAUSTED (nine
// answers in a row): that is the effect measured here, not a failure of the test.
func busyOnAHarshWire(t *testing.T, w int) uint32 {
	t.Helper()
	conf := soak.Config()
	link.WithFragWindow(w)(&conf)
	p := newPair(t, conf, memory.WithImpairment(memory.Harsh(soakSeed())))
	c, cancel := context.WithTimeout(context.Background(), 90*time.Second) // the wire is slow, and so is a busy machine
	defer cancel()
	var wg sync.WaitGroup
	for i := range 4 {
		tp := link.Topic{ID: 33 + i, Channel: 2 + i, Acknowledged: true}
		sub, err := p.b.Subscribe(c, tp)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			for range sub { // read at once: a full queue would be a BUSY of another kind
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 30 {
				err := p.a.Publish(c, tp, make([]byte, 600))
				var se *link.StatusError
				if errors.As(err, &se) && se.Code == link.CodeResourceExhausted && w > 1 {
					continue
				}
				if err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	return p.a.Counters().Get(core.RefusedBusy) + p.b.Counters().Get(core.RefusedBusy)
}

// On a lossy wire a fragment that arrives before the first one finds no slot and
// the message is answered BUSY (spec.md 6.2): only with a window of more than one
// fragment can that happen, and nine such answers in a row end the message with
// RESOURCE_EXHAUSTED (6.6). That is why the harsh soak runs with a window of one:
// with the default window one run in thirty of the soak lost a call or a stream
// to it, which no runtime can prevent.
func TestBusyOnALossyWireComesFromTheFragmentWindow(t *testing.T) {
	if testing.Short() {
		t.Skip("two runs over the harsh wire")
	}
	wide, one := busyOnAHarshWire(t, defaultWindow), busyOnAHarshWire(t, 1)
	t.Logf("refused BUSY with the window %d: %d, with 1: %d", defaultWindow, wide, one)
	if wide < 15 || one > 3 {
		t.Fatalf("BUSY with the default window %d, with a window of 1: %d; want many, and next to none", wide, one)
	}
}
