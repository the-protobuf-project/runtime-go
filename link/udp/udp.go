package udp

import (
	"context"
	"fmt"
	"net"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// The unit sizes of spec.md section 4.5: a unit is 24 to 1400 bytes.
const (
	// MinUnit is the smallest unit: a packet of 20 bytes and the CRC trailer.
	MinUnit = 24
	// MaxUnit is the largest unit, and the default.
	MaxUnit = 1400
)

// Option configures Connect, Use and Listen.
type Option func(*options)

type options struct {
	local   string
	mtu     int
	require transport.Bits
}

// WithLocal sets the local address to bind, host:port; the default is every
// address and any port. Connect only.
func WithLocal(addr string) Option { return func(o *options) { o.local = addr } }

// WithMTU sets the unit size stated, 24..1400; the default is 1400.
func WithMTU(n int) Option { return func(o *options) { o.mtu = n } }

// WithRequire names the facts the caller requires; UDP lacks Reliable and Ordered.
func WithRequire(b transport.Bits) Option { return func(o *options) { o.require = b } }

// collect applies the options and checks them, so that every entry point
// refuses a bad unit size or a missing fact the same way.
func collect(opts []Option) (options, error) {
	o := options{mtu: MaxUnit}
	for _, f := range opts {
		f(&o)
	}
	if o.mtu < MinUnit || o.mtu > MaxUnit {
		return o, fmt.Errorf("link/udp: unit size %d outside %d..%d: %w", o.mtu, MinUnit, MaxUnit, link.ErrInvalidArgument)
	}
	return o, transport.Check(facts(o.mtu), o.require)
}

// facts are the facts of a UDP binding: whole datagrams, a weak checksum, no
// order and no promise of arrival.
func facts(mtu int) transport.Facts { return transport.Facts{MTU: mtu, Boundaries: true} }

// Connect binds a socket, fixes the peer at address (host:port) and owns the
// socket. It returns when the socket is bound, not when the session is open;
// ctx covers the resolving and the binding only.
func Connect(ctx context.Context, address string, cfg link.Config, opts ...Option) (link.Link, error) {
	t, err := dial(ctx, address, opts)
	if err != nil {
		return nil, err
	}
	return link.Start(t, cfg, link.Owned)
}

func dial(ctx context.Context, address string, opts []Option) (*sock, error) {
	o, err := collect(opts)
	if err != nil {
		return nil, err
	}
	var d net.Dialer
	if o.local != "" {
		if d.LocalAddr, err = net.ResolveUDPAddr("udp", o.local); err != nil {
			return nil, err
		}
	}
	c, err := d.DialContext(ctx, "udp", address)
	if err != nil {
		return nil, err
	}
	return newSock(c.(*net.UDPConn), o.mtu, true), nil
}

// Use borrows a connected datagram socket (a *net.UDPConn made by net.Dial or
// DialUDP): the link never closes it. It refuses any other net.Conn, and a
// socket that has no remote address, by name. While the link lives it owns
// the read side of the socket: it sets and clears the read deadline.
func Use(conn net.Conn, cfg link.Config, opts ...Option) (link.Link, error) {
	t, err := use(conn, opts)
	if err != nil {
		return nil, err
	}
	// The wrapper is the link's own: closing it ends its reader and leaves the
	// borrowed socket as it was (see sock.Close), so the link owns it.
	return link.Start(t, cfg, link.Owned)
}

func use(conn net.Conn, opts []Option) (*sock, error) {
	o, err := collect(opts)
	if err != nil {
		return nil, err
	}
	u, ok := conn.(*net.UDPConn)
	if !ok || u == nil || u.RemoteAddr() == nil {
		return nil, fmt.Errorf("link/udp: Use needs a connected *net.UDPConn: %w", link.ErrInvalidArgument)
	}
	return newSock(u, o.mtu, false), nil
}
