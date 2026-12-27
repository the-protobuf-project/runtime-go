package can

import (
	"context"
	"errors"

	"github.com/the-protobuf-project/runtime-go/link"
)

// ErrNotImplemented marks a function of the skeleton that has no body yet.
var ErrNotImplemented = errors.New("link/can: not implemented")

// Option configures Connect.
type Option func(*options)

type options struct {
	txID, rxID uint32
	fd         bool
}

// WithIDs sets the CAN identifier this side sends on and the one it receives.
func WithIDs(tx, rx uint32) Option { return func(o *options) { o.txID, o.rxID = tx, rx } }

// WithFD selects CAN FD (a 64-byte unit); without it Link runs over ISO-TP.
func WithFD(on bool) Option { return func(o *options) { o.fd = on } }

// Connect opens a SocketCAN interface (Linux, for example "can0") or an SLCAN
// adapter (macOS, a device path) and owns it.
func Connect(ctx context.Context, device string, cfg link.Config, opts ...Option) (link.Link, error) {
	return nil, ErrNotImplemented
}
