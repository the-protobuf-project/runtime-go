package bluetooth

import (
	"context"
	"errors"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// The GATT profile of Link (spec.md section 4.6).
const (
	ServiceUUID    = "E4112112-D52A-4AB3-9147-E635778DED59"
	ToDeviceUUID   = "F3925508-CCE0-4D66-94C5-053AB5B0AA8B" // Write Without Response: one packet per write
	FromDeviceUUID = "491670C2-B484-46EC-A10E-B152F4391578" // Notify: one packet per notification
)

// The unit size: what a connection allows, between these limits.
const (
	// MinUnit is the unit on the default ATT_MTU of 23.
	MinUnit = 20
	// MaxUnit is the largest unit WithMaxUnit takes.
	MaxUnit = 514
	// DefaultMaxUnit is the limit when WithMaxUnit is not used.
	DefaultMaxUnit = 244
)

// The errors of this package.
var (
	// ErrNoDialer is returned by Connect without [WithDialer]: this package has no Bluetooth stack of its own.
	ErrNoDialer = fmt.Errorf("link/bluetooth: Connect needs WithDialer, no Bluetooth stack is built in: %w", link.ErrUnsupported)
	// ErrDisconnected is the reason of a Down event: the notifications of the client ended.
	ErrDisconnected = errors.New("link/bluetooth: disconnected")
	// ErrUnitTooLarge is returned by Send for a unit that the connection cannot take in one write.
	ErrUnitTooLarge = errors.New("link/bluetooth: unit larger than one write")
)

// Client is a connected GATT client with the Link service discovered. A program implements it over the
// Bluetooth stack it uses; a test implements it in memory.
type Client interface {
	// Subscribe enables notifications on "from device" and returns when the stack has reported that it succeeded.
	// The channel gives one packet for each notification, in order, and closes at a disconnect. The packets are
	// Link's to keep. A client never drops one: when it cannot hand one over, it disconnects. The client disables
	// the notifications, and may close the channel, when ctx ends.
	Subscribe(ctx context.Context) (<-chan []byte, error)
	// Write sends one packet to "to device" and returns when the stack took it. While the stack cannot accept a
	// write it waits, until ctx ends. It does not keep the packet after it returned.
	Write(ctx context.Context, packet []byte) error
	// MTU returns min(ATT_MTU - 3, what the stack allows for one write), at least 20. It is safe to call from any goroutine.
	MTU() int
	// Close disconnects.
	Close() error
}

// Dialer scans for [ServiceUUID], connects to the peripheral that target names, discovers the two characteristics and
// returns the client. What a target is (a name, an address, an identifier) is for the dialer to say.
type Dialer func(ctx context.Context, target string) (Client, error)

// Option configures Connect and Use.
type Option func(*options)

type options struct {
	maxUnit int
	reports bool
	require transport.Bits
	dial    Dialer
}

// WithMaxUnit caps the unit size, 20..514; the default is 244.
func WithMaxUnit(n int) Option { return func(o *options) { o.maxUnit = n } }

// WithDialer gives Connect the Bluetooth stack to connect with. Use ignores it.
func WithDialer(d Dialer) Option { return func(o *options) { o.dial = d } }

// WithCompletionReports says that Write of the client returns only when the stack reported that it sent the packet, and
// the transport then states Reliable. Do not use it for a stack that only says when it can accept the next write, as
// CoreBluetooth does (spec.md section 4.6): a lost packet would not be noticed in time.
func WithCompletionReports() Option { return func(o *options) { o.reports = true } }

// WithRequire names the facts the caller requires; without [WithCompletionReports] a connection lacks Reliable.
func WithRequire(b transport.Bits) Option { return func(o *options) { o.require = b } }

func (o options) facts(unit int) transport.Facts {
	return transport.Facts{MTU: unit, Boundaries: true, Integrity: true, Ordered: true, Reliable: o.reports}
}

func collect(opts []Option) (options, error) {
	o := options{maxUnit: DefaultMaxUnit}
	for _, f := range opts {
		f(&o)
	}
	if o.maxUnit < MinUnit || o.maxUnit > MaxUnit {
		return o, fmt.Errorf("link/bluetooth: unit size %d outside %d..%d: %w", o.maxUnit, MinUnit, MaxUnit, link.ErrInvalidArgument)
	}
	return o, transport.Check(o.facts(o.maxUnit), o.require)
}

// Connect connects to the peripheral that target names, with the dialer of [WithDialer], and owns the connection:
// closing the link disconnects. It returns when the client is connected, not when the session is open; ctx covers the
// connecting only. A connection that ends is not made again: the link goes down, and the program connects anew.
func Connect(ctx context.Context, target string, cfg link.Config, opts ...Option) (link.Link, error) {
	o, err := collect(opts)
	if err != nil {
		return nil, err
	}
	if o.dial == nil {
		return nil, ErrNoDialer
	}
	if cerr := ctx.Err(); cerr != nil {
		return nil, cerr
	}
	c, err := o.dial(ctx, target)
	if err != nil {
		return nil, err
	}
	if c == nil {
		return nil, fmt.Errorf("link/bluetooth: the dialer gave no client: %w", link.ErrInvalidArgument)
	}
	return link.Start(newConn(c, o, true), cfg, link.Owned)
}

// Use borrows a connected client: the link never disconnects it. While the link lives it owns the notifications of the
// client, and closing the link ends the context of Subscribe. The errors are those of [Connect].
func Use(c Client, cfg link.Config, opts ...Option) (link.Link, error) {
	o, err := collect(opts)
	if err != nil {
		return nil, err
	}
	if c == nil {
		return nil, fmt.Errorf("link/bluetooth: no client: %w", link.ErrInvalidArgument)
	}
	return link.Start(newConn(c, o, false), cfg, link.Owned) // the transport is the link's own; the client stays the caller's
}
