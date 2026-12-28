package can

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// Slcan is the port over a USB CAN adapter that speaks the Lawicel text protocol ("slcan", also called SLCAN or
// LAWICEL): classic frames only.
//
// NOT RUN: written FROM MEMORY of the protocol, with no adapter and no description of it at hand; it has never
// sent a byte to a real adapter. The tests use a fake adapter written from the same memory, so they show that the
// two halves agree, not that either is right. To be checked on an adapter: the command letters (S0 to S8, O, C, Z0),
// the answers (CR, BEL, "z" CR, "Z" CR), whether the adapter wants the frame lines with a CR or with a CR and an LF, and
// what its firmware does with a full queue. Limits that are known by design: the port takes the adapter's "z"
// as EvSent, which says the adapter took the frame, a weaker word than "on the bus" (an N_As that ends does not mean
// that the frame did not go out); Abort cannot drop a queued frame and returns 0; the state is always error-active, so
// bus-off and the controller's overruns are not seen.
type Slcan struct {
	tr   transport.Transport
	q    *eventQueue
	out  chan []byte
	done chan struct{}
	once sync.Once
	mu   sync.Mutex
	tags []uint32
	up   bool
}

var _ Port = (*Slcan)(nil)

// NewSlcan joins the port to a transport of raw bytes of the adapter's line (from [serial.OpenBytes], or a test double). The
// port owns it and closes it.
func NewSlcan(tr transport.Transport, bitRate int) (*Slcan, error) {
	rate, ok := slcanRates[bitRate]
	if !ok {
		_ = tr.Close()
		return nil, fmt.Errorf("link/can: slcan has no bit rate of %d: %w", bitRate, link.ErrInvalidArgument)
	}
	p := &Slcan{tr: tr, q: newEventQueue(256), out: make(chan []byte, 16), done: make(chan struct{})}
	go p.read([]byte{'C', '\r', 'S', rate, '\r', 'Z', '0', '\r', 'O', '\r'})
	go p.write()
	return p, nil
}

// Caps: frames leave in the order they are written; no FD.
func (p *Slcan) Caps() Caps { return CapFIFO }

// State is stopped until the adapter has been started and after the line went down, and error-active between.
func (p *Slcan) State() State {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.up {
		return ErrorActive
	}
	return Stopped
}

// Notify has a token when Next may have an event.
func (p *Slcan) Notify() <-chan struct{} { return p.q.wake }

// Next gives the next event.
func (p *Slcan) Next() (Event, bool) { return p.q.next() }

// Abort cannot drop a frame that the adapter has: it returns 0.
func (p *Slcan) Abort() int { return 0 }

// Recover is [ErrBadState]: the port never sees bus-off.
func (p *Slcan) Recover() error { return ErrBadState }

// Close sends "C" to the adapter, best effort, and closes the line.
func (p *Slcan) Close() error {
	var err error
	p.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		_ = p.tr.Send(ctx, []byte{'C', '\r'})
		cancel()
		close(p.done)
		err = p.tr.Close()
	})
	return err
}

// Write queues the frame for the adapter; an FD frame is [link.ErrUnsupported].
func (p *Slcan) Write(f Frame, tag uint32) error {
	line, ok := slcanEncode(f)
	if !ok {
		return fmt.Errorf("link/can: slcan takes classic frames: %w", link.ErrUnsupported)
	}
	if p.State() != ErrorActive {
		return ErrBusOff
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	select {
	case p.out <- line:
		p.tags = append(p.tags, tag)
		return nil
	default:
		return ErrQueueFull
	}
}

// write is the goroutine that hands the lines to the line, one by one.
func (p *Slcan) write() {
	for {
		select {
		case line := <-p.out:
			if p.tr.Send(context.Background(), line) != nil {
				return
			}
		case <-p.done:
			return
		}
	}
}

// read is the goroutine that starts the adapter when the line is up and turns its lines into events.
func (p *Slcan) read(start []byte) {
	var lines slcanLines
	for ev := range p.tr.Events() {
		switch ev.Kind {
		case transport.Up:
			if p.tr.Send(context.Background(), start) == nil {
				p.setUp(true)
			}
		case transport.Down:
			p.setUp(false)
		case transport.Received:
			for _, l := range lines.feed(ev.Data) {
				p.line(l)
			}
		}
	}
	p.setUp(false)
}

// setUp records that the adapter is started or not, and tells the driver.
func (p *Slcan) setUp(up bool) {
	p.mu.Lock()
	changed := p.up != up
	p.up = up
	p.mu.Unlock()
	if changed {
		s := Stopped
		if up {
			s = ErrorActive
		}
		p.q.push(Event{Kind: EvState, State: s})
	}
}

// line acts on one line from the adapter: a frame received, or the answer for the oldest frame written.
func (p *Slcan) line(l []byte) {
	f, kind := slcanDecode(l)
	switch kind {
	case slcanFrame:
		p.q.push(Event{Kind: EvFrame, Frame: f})
	case slcanConfirm, slcanBell:
		p.mu.Lock()
		defer p.mu.Unlock()
		if len(p.tags) > 0 { // a BEL for a command that is not a frame is taken for the oldest frame: from memory
			p.q.push(Event{Kind: EvSent, Tag: p.tags[0], OK: kind == slcanConfirm})
			p.tags = p.tags[1:]
		}
	}
}
