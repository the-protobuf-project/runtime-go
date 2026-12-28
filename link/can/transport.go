package can

import (
	"context"
	"errors"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can/isotp"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// Transport is a [transport.Transport] over a [Driver]: one goroutine runs the pass
// of the engine when the port has an event, when a timer is due, or when Link offers a unit. The
// events for Link leave through one channel, in order: Up with the unit size, Received, Down.
type Transport struct {
	d      *Driver
	o      options
	own    bool // Close closes the port
	events chan transport.Event
	send   chan *sendReq
	done   chan struct{}
	exited chan struct{}
	once   sync.Once
	shown  isotp.Counters
}

type sendReq struct {
	unit []byte
	done chan error
}

var _ transport.Transport = (*Transport)(nil)

// NewTransport makes the transport of a port the caller opened: Close never closes the port. The
// options are the ones of [Connect]; the facts are Boundaries and Ordered, with the unit size U.
func NewTransport(port Port, opts ...Option) (*Transport, error) {
	o, err := collect(opts)
	if err != nil {
		return nil, err
	}
	return newTransport(port, o, false)
}

func newTransport(port Port, o options, own bool) (*Transport, error) {
	d, err := newDriver(port, o)
	if err != nil {
		return nil, err
	}
	t := &Transport{d: d, o: o, own: own, events: make(chan transport.Event), send: make(chan *sendReq),
		done: make(chan struct{}), exited: make(chan struct{})}
	go t.loop()
	return t, nil
}

// Facts returns the facts of the binding with the unit size: Boundaries and Ordered.
func (t *Transport) Facts() transport.Facts { return facts(t.o.unit) }

// Events returns the stream: Up, Received and Down, in order.
func (t *Transport) Events() <-chan transport.Event { return t.events }

// Stats are the counters of the binding (the ones of [WithStats], or its own).
func (t *Transport) Stats() *Stats { return t.o.stats }

// Send gives the engine one unit and returns when it has taken it, which is when no other unit is on
// its way. A unit that meets a transport that is down is dropped without an error: the Down event told Link.
func (t *Transport) Send(ctx context.Context, unit []byte) error {
	if len(unit) == 0 || len(unit) > t.o.unit {
		return ErrUnitTooLarge
	}
	r := &sendReq{unit: unit, done: make(chan error, 1)}
	select {
	case t.send <- r:
	case <-ctx.Done():
		return ctx.Err()
	case <-t.done:
		return link.ErrClosed
	}
	return <-r.done
}

// Close ends the goroutine and the Events channel, and closes the port when Connect opened it.
func (t *Transport) Close() error {
	t.once.Do(func() { close(t.done) })
	<-t.exited
	if t.own {
		return t.d.port.Close()
	}
	return nil
}

// toEvent turns what the driver has for Link into the event of the transport interface.
func toEvent(n Notice) transport.Event {
	switch n.Kind {
	case NoticeUp:
		return transport.Event{Kind: transport.Up, Size: n.Size}
	case NoticeDown:
		return transport.Event{Kind: transport.Down, Err: ErrTransportDown}
	}
	return transport.Event{Kind: transport.Received, Data: n.Unit}
}

// ErrTransportDown is the reason of a Down event: the controller is in bus-off or stopped.
var ErrTransportDown = errors.New("link/can: the controller is in bus-off or stopped")

// accept hands a unit to the engine; a transport that is down drops it.
func (t *Transport) accept(unit []byte) error {
	if err := t.d.Offer(unit); err != nil && !errors.Is(err, ErrDown) {
		return err
	}
	return nil
}

func (t *Transport) loop() {
	defer close(t.exited)
	defer close(t.events)
	for {
		t.d.Pass(t.o.clock.Now())
		t.publish()
		var out chan<- transport.Event
		var ev transport.Event
		if n, ok := t.d.Peek(); ok {
			ev, out = toEvent(n), t.events
		}
		var in chan *sendReq
		if !t.d.Up() || t.d.Idle() {
			in = t.send
		}
		alarm, stop := (<-chan struct{})(nil), func() {}
		if due := t.d.Due(); due != isotp.NoTime {
			alarm, stop = t.o.clock.Alarm(due)
		}
		select {
		case out <- ev:
			t.d.Pop()
		case r := <-in:
			r.done <- t.accept(r.unit)
		case <-t.d.port.Notify():
		case <-alarm:
		case <-t.done:
			stop()
			return
		}
		stop()
	}
}

// publish copies the counters out and tells the application what happened on the bus.
func (t *Transport) publish() {
	if c := t.d.Counters(); c != t.shown {
		t.shown = c
		t.o.stats.store(c)
	}
	for _, n := range t.d.Notes() {
		if t.o.onNote != nil {
			t.o.onNote(n)
		}
	}
}
