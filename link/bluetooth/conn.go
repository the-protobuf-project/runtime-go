package bluetooth

import (
	"context"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// conn is the transport over a client. One goroutine subscribes and is the only one that sends on events, so Up, UnitSize,
// Received and Down leave in the order in which they happened.
type conn struct {
	c      Client
	o      options
	own    bool // Close disconnects the client
	ctx    context.Context
	cancel context.CancelFunc
	events chan transport.Event
	resize chan struct{} // Send saw another unit size
	down   chan struct{} // closed when the notifications ended
	exited chan struct{}
	once   sync.Once
	err    error
}

var _ transport.Transport = (*conn)(nil)

func newConn(c Client, o options, own bool) *conn {
	t := &conn{c: c, o: o, own: own, events: make(chan transport.Event), resize: make(chan struct{}, 1),
		down: make(chan struct{}), exited: make(chan struct{})}
	t.ctx, t.cancel = context.WithCancel(context.Background())
	go t.loop()
	return t
}

// unit is the unit size now.
func (t *conn) unit() int { return min(max(t.c.MTU(), MinUnit), t.o.maxUnit) }

// Facts returns the facts of the binding with the unit size now.
func (t *conn) Facts() transport.Facts { return t.o.facts(t.unit()) }

// Events returns the stream: Up, UnitSize, Received and Down, in order.
func (t *conn) Events() <-chan transport.Event { return t.events }

// Send writes one unit and returns when the stack took it. A unit for a connection that has ended is dropped without an
// error: the Down event tells Link.
func (t *conn) Send(ctx context.Context, unit []byte) error {
	if t.ctx.Err() != nil {
		return link.ErrClosed
	}
	select {
	case <-t.down:
		return nil
	default:
	}
	select { // the loop compares the size with the one it reported last
	case t.resize <- struct{}{}:
	default:
	}
	if len(unit) == 0 || len(unit) > t.unit() {
		return ErrUnitTooLarge
	}
	// The write ends with the connection too, for a client that does not notice it in Write.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(t.ctx, cancel)()
	return t.c.Write(ctx, unit)
}

// Close ends the subscription and the Events channel, and disconnects a client that Connect made. It is safe to call twice.
func (t *conn) Close() error {
	t.once.Do(func() {
		t.cancel()
		if t.own {
			t.err = t.c.Close()
		}
		<-t.exited
	})
	return t.err
}

// emit sends one event, or returns false when the transport is closed.
func (t *conn) emit(ev transport.Event) bool {
	select {
	case t.events <- ev:
		return true
	case <-t.ctx.Done():
		return false
	}
}

// loop subscribes, reports Up once the subscription stands, and passes the notifications on until they end or Close.
func (t *conn) loop() {
	defer close(t.exited)
	defer close(t.events)
	in, err := t.c.Subscribe(t.ctx)
	if err == nil {
		size := t.unit()
		if !t.emit(transport.Event{Kind: transport.Up, Size: size}) {
			return
		}
		if !t.pass(in, size) {
			return
		}
		err = ErrDisconnected
	}
	close(t.down)
	if t.emit(transport.Event{Kind: transport.Down, Err: err}) {
		<-t.ctx.Done()
	}
}

// pass moves notifications to Link and reports a unit size that changed. It returns true when the notifications ended
// and false when the transport is closed.
func (t *conn) pass(in <-chan []byte, size int) bool {
	for {
		var ev transport.Event
		select {
		case data, ok := <-in:
			if !ok {
				return t.ctx.Err() == nil
			}
			ev = transport.Event{Kind: transport.Received, Data: data}
		case <-t.resize:
		case <-t.ctx.Done():
			return false
		}
		if n := t.unit(); n != size {
			size = n
			if !t.emit(transport.Event{Kind: transport.UnitSize, Size: n}) {
				return false
			}
		}
		if ev.Kind != 0 && !t.emit(ev) {
			return false
		}
	}
}
