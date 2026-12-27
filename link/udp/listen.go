package udp

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link"
)

// acceptBacklog is how many new addresses wait for Accept before datagrams
// from further new addresses are dropped (the device sends again).
const acceptBacklog = 16

// Listener binds one UDP port and gives one link for each remote address.
type Listener struct {
	conn    *net.UDPConn
	cfg     link.Config
	mtu     int
	mu      sync.Mutex
	peers   map[netip.AddrPort]*peer
	accept  chan *peer
	done    chan struct{}
	exited  chan struct{}
	closing sync.Once
}

// Listen binds address and starts reading; ctx covers the binding only. WithLocal
// is ignored: address is the local one.
func Listen(ctx context.Context, address string, cfg link.Config, opts ...Option) (*Listener, error) {
	o, err := collect(opts)
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	pc, err := lc.ListenPacket(ctx, "udp", address)
	if err != nil {
		return nil, err
	}
	l := &Listener{conn: pc.(*net.UDPConn), cfg: cfg, mtu: o.mtu, peers: map[netip.AddrPort]*peer{},
		accept: make(chan *peer, acceptBacklog), done: make(chan struct{}), exited: make(chan struct{})}
	go l.read()
	return l, nil
}

// Accept waits for a datagram from an address that has no link yet and returns
// the link for it, owned: closing it frees the address, so that the next datagram
// from it makes a new link. It returns when ctx ends or the listener closes.
func (l *Listener) Accept(ctx context.Context) (link.Link, error) {
	lk, _, err := l.AcceptFrom(ctx)
	return lk, err
}

// AcceptFrom is Accept with the remote address of the new link.
func (l *Listener) AcceptFrom(ctx context.Context) (link.Link, net.Addr, error) {
	p, err := l.acceptPeer(ctx)
	if err != nil {
		return nil, nil, err
	}
	lk, err := link.Start(p, l.cfg, link.Owned)
	if err != nil {
		return nil, nil, err
	}
	return lk, net.UDPAddrFromAddrPort(p.addr), nil
}

func (l *Listener) acceptPeer(ctx context.Context) (*peer, error) {
	select {
	case p := <-l.accept:
		return p, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-l.done:
		return nil, ErrClosed
	}
}

// Addr returns the bound address.
func (l *Listener) Addr() net.Addr { return l.conn.LocalAddr() }

// Close closes the socket and every link it accepted. It is safe to call twice.
func (l *Listener) Close() error {
	var err error
	l.closing.Do(func() {
		close(l.done)
		err = l.conn.Close()
		<-l.exited
		l.mu.Lock()
		peers := l.peers
		l.peers = map[netip.AddrPort]*peer{}
		l.mu.Unlock()
		for _, p := range peers {
			_ = p.Close()
		}
	})
	return err
}

// read dispatches each datagram to the peer of its address, making the peer
// when the address is new. A full queue of one peer loses its datagram only.
func (l *Listener) read() {
	defer close(l.exited)
	buf := make([]byte, l.mtu+1)
	for {
		n, from, err := l.conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue // a refusal reported for an earlier send; the socket is fine
		}
		if n > l.mtu {
			continue
		}
		l.dispatch(netip.AddrPortFrom(from.Addr().Unmap(), from.Port()), append([]byte(nil), buf[:n]...))
	}
}

func (l *Listener) dispatch(from netip.AddrPort, data []byte) {
	l.mu.Lock()
	p := l.peers[from]
	if p == nil {
		if len(l.accept) == cap(l.accept) { // this reader is the only sender: a free place stays free
			l.mu.Unlock()
			return // backlog full: this address is not accepted now, the device sends again
		}
		p = newPeer(l, from)
		l.peers[from] = p
		l.accept <- p
	}
	l.mu.Unlock()
	p.put(data)
}

func (l *Listener) forget(p *peer) {
	l.mu.Lock()
	if l.peers[p.addr] == p {
		delete(l.peers, p.addr)
	}
	l.mu.Unlock()
}
