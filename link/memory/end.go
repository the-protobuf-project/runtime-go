package memory

import (
	"context"
	"errors"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// ErrClosed is returned by Send after Close.
var ErrClosed = errors.New("link/memory: end closed")

// ErrUnitTooLarge is returned by Send for a unit above the unit size of a wire
// that states boundaries.
var ErrUnitTooLarge = errors.New("link/memory: unit larger than the unit size")

// End is one end of a [Wire]. It is a [transport.Transport]: the target of
// Connect and Use, and what a test uses to drive a transport by hand. Its
// Events channel is closed by Close and only by it: after a Cut the end sends
// Down, and Up again after a Restore.
type End struct {
	w      *Wire
	out    *lane
	mu     sync.Mutex
	q      []transport.Event
	up     bool
	closed bool
	wake   chan struct{}
	done   chan struct{}
	events chan transport.Event
	once   sync.Once
}

var _ transport.Transport = (*End)(nil)

func newEnd(w *Wire, out *lane) *End {
	return &End{w: w, out: out, wake: make(chan struct{}, 1), done: make(chan struct{}),
		events: make(chan transport.Event)}
}

// Facts returns the facts of the wire with its unit size now.
func (e *End) Facts() transport.Facts { return e.w.Facts() }

// Events returns the one ordered stream of Up, UnitSize, Received and Down.
// The first call starts the goroutine that feeds it; Close ends it. Units
// wait in an unbounded queue, so a slow reader never loses one.
func (e *End) Events() <-chan transport.Event {
	e.once.Do(func() { go e.pump() })
	return e.events
}

// Send hands the unit to the wire, which copies it: the caller may reuse it
// at once. A unit sent while the wire is down is lost, as one in the air is.
func (e *End) Send(ctx context.Context, unit []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	closed, up := e.closed, e.up
	e.mu.Unlock()
	switch {
	case closed:
		return ErrClosed
	case e.w.facts.Boundaries && len(unit) > int(e.w.size.Load()):
		return ErrUnitTooLarge
	case !up:
		e.out.lose()
		return nil
	}
	e.out.send(unit)
	return nil
}

// Close closes this end and takes the wire down: the other end gets a Down
// event with [ErrPeerClosed]. The Events channel is closed. It is safe to call twice.
func (e *End) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed, e.up, e.q = true, false, nil
	e.mu.Unlock()
	close(e.done)
	e.once.Do(func() { go e.pump() })
	for _, x := range e.w.ends {
		x.out.reset()
	}
	for _, x := range e.w.ends {
		if x != e {
			x.setDown(ErrPeerClosed)
		}
	}
	return nil
}

func (e *End) isClosed() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.closed
}

// push queues an event for the reader; the caller holds e.mu.
func (e *End) push(ev transport.Event) {
	e.q = append(e.q, ev)
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

func (e *End) setUp() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.up && !e.closed {
		e.up = true
		e.push(transport.Event{Kind: transport.Up, Size: int(e.w.size.Load())})
	}
}

func (e *End) setDown(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.up {
		e.up = false
		e.push(transport.Event{Kind: transport.Down, Err: err})
	}
}

func (e *End) sizeChanged(n int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.up {
		e.push(transport.Event{Kind: transport.UnitSize, Size: n})
	}
}

// deliver queues a unit that arrived; a unit for an end that is down is lost.
func (e *End) deliver(data []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.up {
		e.push(transport.Event{Kind: transport.Received, Data: data})
	}
}

// pump moves the queue to the Events channel, in order, until Close.
func (e *End) pump() {
	defer close(e.events)
	for {
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return
		}
		if len(e.q) == 0 {
			e.mu.Unlock()
			select {
			case <-e.wake:
				continue
			case <-e.done:
				return
			}
		}
		ev := e.q[0]
		e.q[0] = transport.Event{}
		e.q = e.q[1:]
		e.mu.Unlock()
		select {
		case e.events <- ev:
		case <-e.done:
			return
		}
	}
}
