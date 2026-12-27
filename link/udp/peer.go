package udp

import (
	"context"
	"net/netip"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// peerQueue is how many datagrams of one address wait for its reader; more are lost, as UDP may.
const peerQueue = 64

// peer is the transport of one remote address of a [Listener]. It shares the
// socket: it never closes it, and its Send writes to the address.
type peer struct {
	l      *Listener
	addr   netip.AddrPort
	in     chan []byte
	events chan transport.Event
	done   chan struct{}
	once   sync.Once
	exited chan struct{}
}

var _ transport.Transport = (*peer)(nil)

func newPeer(l *Listener, addr netip.AddrPort) *peer {
	p := &peer{l: l, addr: addr, in: make(chan []byte, peerQueue), events: make(chan transport.Event),
		done: make(chan struct{}), exited: make(chan struct{})}
	go p.forward()
	return p
}

// put queues a datagram of the address; it never blocks the reader of the socket.
func (p *peer) put(data []byte) {
	select {
	case p.in <- data:
	default:
	}
}

// Facts returns the facts of the binding with the unit size of the listener.
func (p *peer) Facts() transport.Facts { return facts(p.l.mtu) }

// Events returns the stream: Up, then Received for each datagram of the address.
func (p *peer) Events() <-chan transport.Event { return p.events }

// Send writes one datagram to the address.
func (p *peer) Send(ctx context.Context, unit []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-p.done:
		return ErrClosed
	case <-p.l.done:
		return ErrClosed
	default:
	}
	if len(unit) > p.l.mtu {
		return ErrUnitTooLarge
	}
	if _, err := p.l.conn.WriteToUDPAddrPort(unit, p.addr); err != nil && !refused(err) {
		return err
	}
	return nil
}

// Close frees the address and closes the Events channel; the socket stays.
func (p *peer) Close() error {
	p.once.Do(func() {
		close(p.done)
		p.l.forget(p)
		<-p.exited
	})
	return nil
}

func (p *peer) forward() {
	defer close(p.exited)
	defer close(p.events)
	ev := transport.Event{Kind: transport.Up, Size: p.l.mtu}
	for {
		select {
		case p.events <- ev:
		case <-p.done:
			return
		}
		select {
		case d := <-p.in:
			ev = transport.Event{Kind: transport.Received, Data: d}
		case <-p.done:
			return
		}
	}
}
