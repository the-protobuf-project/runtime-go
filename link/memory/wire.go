package memory

import (
	"errors"
	"sync/atomic"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// ErrCut is the reason of the Down event after [Wire.Cut].
var ErrCut = errors.New("link/memory: wire cut")

// ErrPeerClosed is the reason of the Down event of an end whose peer closed.
var ErrPeerClosed = errors.New("link/memory: peer closed")

// WireOption configures [NewWire].
type WireOption func(*Wire)

// WithFacts sets the facts the wire states; the default is boundaries, integrity,
// ordered and reliable with a unit size of 244. An impairment lowers the facts it
// breaks: drop and a lost unit take Reliable, corruption takes Integrity, and
// repeat, reorder and delay take Ordered.
func WithFacts(f transport.Facts) WireOption { return func(w *Wire) { w.facts = f } }

// WithImpairment makes the wire spoil what it carries. A bad wire states
// neither integrity nor reliable when its fates can break them.
func WithImpairment(i Impairment) WireOption { return func(w *Wire) { w.imp = i } }

// WithManualTime makes the delays of an impairment follow [Wire.Advance] instead
// of the clock, so that a test runs without sleeping and replays exactly.
func WithManualTime() WireOption { return func(w *Wire) { w.manual = true } }

// Wire is two connected ends. Both start up; [Wire.Cut] takes them down and
// [Wire.Restore] up again.
type Wire struct {
	facts  transport.Facts
	imp    Impairment
	manual bool
	start  time.Time
	vnow   atomic.Uint64
	size   atomic.Int64
	ends   [2]*End
}

// NewWire returns a wire with two ends, both up.
func NewWire(opts ...WireOption) *Wire {
	w := &Wire{start: time.Now(), facts: transport.Facts{
		MTU: 244, Boundaries: true, Integrity: true, Ordered: true, Reliable: true}}
	for _, o := range opts {
		o(w)
	}
	if w.facts.MTU == 0 {
		w.facts.MTU = 244
	}
	w.size.Store(int64(w.facts.MTU))
	if w.imp.ReorderHold == 0 {
		w.imp.ReorderHold = 20 * time.Millisecond
	}
	im := w.imp
	w.facts.Reliable = w.facts.Reliable && im.Drop == 0
	w.facts.Integrity = w.facts.Integrity && im.Corrupt == 0
	w.facts.Ordered = w.facts.Ordered && im.Repeat == 0 && im.Reorder == 0 && im.Delay == 0
	la := newLane(w, im, im.Seed)
	lb := newLane(w, im, mix(im.Seed))
	w.ends = [2]*End{newEnd(w, la), newEnd(w, lb)}
	la.dst, lb.dst = w.ends[1], w.ends[0]
	for _, e := range w.ends {
		e.setUp()
	}
	return w
}

// A returns the first end.
func (w *Wire) A() *End { return w.ends[0] }

// B returns the second end.
func (w *Wire) B() *End { return w.ends[1] }

// Facts returns the facts both ends state, with the unit size now.
func (w *Wire) Facts() transport.Facts {
	f := w.facts
	f.MTU = int(w.size.Load())
	return f
}

// Stats returns the counters of the two directions: from A to B, and from B to A.
func (w *Wire) Stats() (aToB, bToA Stats) {
	return w.ends[0].out.snapshot(), w.ends[1].out.snapshot()
}

func (w *Wire) now() uint64 {
	if w.manual {
		return w.vnow.Load()
	}
	return uint64(time.Since(w.start) / time.Millisecond)
}

// Advance moves the manual clock of the wire (see [WithManualTime]) forward by d
// and delivers what became due. On a wire with the real clock it only delivers
// what is due.
func (w *Wire) Advance(d time.Duration) {
	if w.manual {
		w.vnow.Add(ms(d))
	}
	for _, e := range w.ends {
		e.out.advance()
	}
}

// Cut takes both ends down: units in the air are lost, each end gets a Down
// event with [ErrCut], and a Send that follows loses its unit, until [Wire.Restore].
func (w *Wire) Cut() {
	for _, e := range w.ends {
		e.out.reset()
	}
	for _, e := range w.ends {
		e.setDown(ErrCut)
	}
}

// Restore takes both ends up again, each with an Up event, unless one was closed.
func (w *Wire) Restore() {
	if w.ends[0].isClosed() || w.ends[1].isClosed() {
		return
	}
	for _, e := range w.ends {
		e.setUp()
	}
}

// SetUnitSize changes the unit size of the wire: both ends that are up get a
// UnitSize event. A unit that is longer than the new size is refused by Send.
func (w *Wire) SetUnitSize(n int) {
	w.size.Store(int64(n))
	for _, e := range w.ends {
		e.sizeChanged(n)
	}
}

// Close closes both ends. It is safe to call twice.
func (w *Wire) Close() error {
	for _, e := range w.ends {
		_ = e.Close()
	}
	return nil
}
