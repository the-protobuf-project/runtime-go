package mqtt

import (
	"context"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// inUnit is a received unit on its way to a link, with the signal that it was taken.
type inUnit struct {
	c    *conn
	data []byte
	done chan struct{}
}

// port is the transport of one device: the events of the connection and the
// units of that device's topic, in order, for one link.
type port struct {
	h      *hub
	id     string
	out    string // the topic this end publishes on for the device
	events chan transport.Event
	in     chan inUnit
	wake   chan struct{}
	done   chan struct{}
	exited chan struct{}
	once   sync.Once
	own    bool // closing the port closes the hub (a device)

	onClose func() // called once when the port is closed, or nil

	mu   sync.Mutex
	want *conn // the connection the link should be up on, or nil
	upOn *conn // the connection of the last Up that the link took, or nil
}

var _ transport.Transport = (*port)(nil)

// newPort makes the port of a device and registers it with the hub; the caller starts its link.
func (h *hub) newPort(id string, dir Direction, own bool) (*port, error) {
	out, err := TopicName(h.o.prefix, id, dir)
	if err != nil {
		return nil, err
	}
	p := &port{h: h, id: id, out: out, events: make(chan transport.Event), in: make(chan inUnit, 1),
		wake: make(chan struct{}, 1), done: make(chan struct{}), exited: make(chan struct{}), own: own}
	h.mu.Lock()
	h.ports[id] = p
	p.want = h.cur
	h.mu.Unlock()
	go p.forward()
	return p, nil
}

// setWant tells the port which connection is up now (nil: none).
func (p *port) setWant(c *conn) {
	p.mu.Lock()
	p.want = c
	p.mu.Unlock()
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Facts returns the facts of the binding with the configured unit size.
func (p *port) Facts() transport.Facts { return facts(p.h.o.unitSize) }

// Events returns the stream: Up, Received and Down, in order.
func (p *port) Events() <-chan transport.Event { return p.events }

// Send publishes one unit with QoS 1 on the connection that the link was told is up.
// A unit that meets no such connection is discarded: the Down event told the link.
func (p *port) Send(ctx context.Context, unit []byte) error {
	p.mu.Lock()
	c := p.upOn
	p.mu.Unlock()
	if c == nil {
		p.h.o.stats.DiscardedAtDown.Add(1)
		return nil
	}
	return c.publish(ctx, p.out, unit)
}

// Close ends the port and its Events channel; a device's port also closes its connection.
func (p *port) Close() error {
	p.shut()
	if p.own {
		p.h.close()
	}
	return nil
}

func (p *port) shut() {
	p.once.Do(func() {
		close(p.done)
		p.h.mu.Lock()
		if p.h.ports[p.id] == p {
			delete(p.h.ports, p.id)
		}
		p.h.mu.Unlock()
		<-p.exited
		if p.onClose != nil {
			p.onClose()
		}
	})
}

// hand gives a unit of connection c to the link and waits until it took it.
func (p *port) hand(c *conn, data []byte) {
	u := inUnit{c, data, make(chan struct{})}
	select {
	case p.in <- u:
	case <-c.dead:
		return
	case <-p.done:
		return
	}
	select {
	case <-u.done:
	case <-c.dead:
	case <-p.done:
	}
}

// emit gives an event to the link. It returns whether the link took it and
// whether the port is still open; a closed abort channel gives the event up.
func (p *port) emit(ev transport.Event, abort <-chan struct{}) (sent, open bool) {
	select {
	case p.events <- ev:
		return true, true
	case <-abort:
		return false, true
	case <-p.done:
		return false, false
	}
}

// forward is the goroutine of the port: it brings the link to the state the hub
// wants (Down before Up, never a unit between), then hands the units over in order.
func (p *port) forward() {
	defer close(p.exited)
	defer close(p.events)
	for {
		p.mu.Lock()
		want, have := p.want, p.upOn
		p.mu.Unlock()
		switch {
		case have != nil && have != want:
			p.mu.Lock()
			p.upOn = nil
			p.mu.Unlock()
			if _, open := p.emit(transport.Event{Kind: transport.Down}, nil); !open {
				return
			}
			continue
		case have == nil && want != nil:
			sent, open := p.emit(transport.Event{Kind: transport.Up, Size: want.unit}, want.dead)
			if !open {
				return
			}
			p.mu.Lock()
			if sent && p.want == want {
				p.upOn = want
			}
			p.mu.Unlock()
			if !sent { // the connection ended before the link took the Up
				select {
				case <-p.wake:
				case <-p.done:
					return
				}
			}
			continue
		}
		select {
		case <-p.wake:
		case u := <-p.in:
			if u.c == have {
				if sent, _ := p.emit(transport.Event{Kind: transport.Received, Data: u.data}, u.c.dead); sent {
					p.h.o.stats.Received.Add(1)
				}
			}
			close(u.done)
		case <-p.done:
			return
		}
	}
}
