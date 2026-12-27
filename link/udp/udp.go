package udp

import (
	"context"
	"errors"
	"net"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// ErrNotImplemented marks a function of the skeleton that has no body yet.
var ErrNotImplemented = errors.New("link/udp: not implemented")

// Option configures Connect, Use and Listen.
type Option func(*options)

type options struct {
	local   string
	mtu     int
	require transport.Bits
}

// WithLocal sets the local address to bind, host:port; the default is every
// address and any port.
func WithLocal(addr string) Option { return func(o *options) { o.local = addr } }

// WithMTU sets the unit size stated, 24..1400; the default is 1400.
func WithMTU(n int) Option { return func(o *options) { o.mtu = n } }

// WithRequire names the facts the caller requires; UDP lacks Reliable.
func WithRequire(b transport.Bits) Option { return func(o *options) { o.require = b } }

// Connect binds a socket, fixes the peer at address (host:port) and owns the
// socket. It returns when the socket is bound, not when the session is open.
func Connect(ctx context.Context, address string, cfg link.Config, opts ...Option) (link.Link, error) {
	return nil, ErrNotImplemented
}

// Use borrows a connected datagram socket: the link never closes it.
func Use(conn net.Conn, cfg link.Config, opts ...Option) (link.Link, error) {
	return nil, ErrNotImplemented
}

// Listener binds one UDP port and gives one link for each remote address.
type Listener struct{}

// Listen binds address and starts reading.
func Listen(ctx context.Context, address string, cfg link.Config, opts ...Option) (*Listener, error) {
	return nil, ErrNotImplemented
}

// Accept waits for a datagram from an address that has no link yet and returns
// the link for it. It returns when ctx ends or the listener closes.
func (l *Listener) Accept(ctx context.Context) (link.Link, error) { return nil, ErrNotImplemented }

// Addr returns the bound address.
func (l *Listener) Addr() net.Addr { return nil }

// Close closes the socket and every link it accepted.
func (l *Listener) Close() error { return ErrNotImplemented }
