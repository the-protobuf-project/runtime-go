package serial

import (
	"context"
	"errors"
	"os"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// ErrNotImplemented marks a function of the skeleton that has no body yet.
var ErrNotImplemented = errors.New("link/serial: not implemented")

// Option configures Connect and Use.
type Option func(*options)

type options struct {
	baud    int
	mtu     int
	require transport.Bits
}

// WithBaud sets the line speed; the default is 115200. Use ignores it.
func WithBaud(n int) Option { return func(o *options) { o.baud = n } }

// WithMTU sets the packet size stated, 20..65535; the default is 128.
func WithMTU(n int) Option { return func(o *options) { o.mtu = n } }

// WithRequire names the facts the caller requires; a line lacks Reliable.
func WithRequire(b transport.Bits) Option { return func(o *options) { o.require = b } }

var _ = setRaw // called by Connect in work package D

// Connect opens the tty at path raw and non-blocking, and owns it.
func Connect(ctx context.Context, path string, cfg link.Config, opts ...Option) (link.Link, error) {
	return nil, ErrNotImplemented
}

// Use borrows an open tty. It never changes its flags, speed or modes.
func Use(tty *os.File, cfg link.Config, opts ...Option) (link.Link, error) {
	return nil, ErrNotImplemented
}
