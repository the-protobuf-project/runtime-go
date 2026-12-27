package bluetooth

import (
	"context"
	"errors"

	"github.com/the-protobuf-project/runtime-go/link"
)

// The GATT profile of Link (spec.md section 4.6).
const (
	ServiceUUID    = "E4112112-D52A-4AB3-9147-E635778DED59"
	ToDeviceUUID   = "F3925508-CCE0-4D66-94C5-053AB5B0AA8B" // Write Without Response: one packet per write
	FromDeviceUUID = "491670C2-B484-46EC-A10E-B152F4391578" // Notify: one packet per notification
)

// ErrNotImplemented marks a function of the skeleton that has no body yet.
var ErrNotImplemented = errors.New("link/bluetooth: not implemented")

// Client is a connected GATT client with the Link service discovered. The
// library behind Connect implements it; so can a program or a test.
type Client interface {
	// Subscribe enables notifications on "from device" and returns them, one
	// packet each, in order. The channel closes at a disconnect.
	Subscribe(ctx context.Context) (<-chan []byte, error)
	// Write sends one packet to "to device" and returns when the stack took it.
	Write(ctx context.Context, packet []byte) error
	// MTU returns min(ATT_MTU - 3, what the stack allows), at least 20.
	MTU() int
	// Close disconnects.
	Close() error
}

// Option configures Connect and Use.
type Option func(*options)

type options struct{ maxUnit int }

// WithMaxUnit caps the unit size, 20..514; the default is 244.
func WithMaxUnit(n int) Option { return func(o *options) { o.maxUnit = n } }

// Connect scans for the Link service, connects to the peripheral named or
// addressed by target, and owns the connection.
func Connect(ctx context.Context, target string, cfg link.Config, opts ...Option) (link.Link, error) {
	return nil, ErrNotImplemented
}

// Use borrows a connected client: the link never disconnects it.
func Use(c Client, cfg link.Config, opts ...Option) (link.Link, error) {
	return nil, ErrNotImplemented
}
