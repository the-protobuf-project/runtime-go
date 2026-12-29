package serial

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// ErrNotImplemented is returned on a platform that is not macOS, Windows or Linux (and
// on Linux on PowerPC): the serial transport has no code for it.
var ErrNotImplemented = errors.New("link/serial: not implemented on this platform")

// Defaults of the options.
const (
	// DefaultBaud is the line speed of Connect when WithBaud is not used.
	DefaultBaud = 115200
	// DefaultMTU is the packet size stated when WithMTU is not used.
	DefaultMTU = 128
)

// Option configures Connect and Use.
type Option func(*options)

type options struct {
	baud    int
	mtu     int
	hwflow  bool
	require transport.Bits
}

// WithBaud sets the line speed; the default is 115200. A speed that the kernel
// has no constant for is set through IOSSIOSPEED on macOS and BOTHER on Linux,
// and the driver may still refuse it. Use ignores it.
func WithBaud(n int) Option { return func(o *options) { o.baud = n } }

// WithMTU sets the packet size stated, 20..65535; the default is 128. It counts
// packet bytes only, not the frame (spec.md section 4.2).
func WithMTU(n int) Option { return func(o *options) { o.mtu = n } }

// WithRTSCTS turns hardware flow control on; the default is none. Use ignores it.
func WithRTSCTS() Option { return func(o *options) { o.hwflow = true } }

// WithRequire names the facts the caller requires; a line lacks Reliable.
func WithRequire(b transport.Bits) Option { return func(o *options) { o.require = b } }

// facts are the facts of a serial line: a byte stream that keeps its order and
// promises nothing else. The mtu is the packet size, configured.
func facts(mtu int) transport.Facts { return transport.Facts{MTU: mtu, Ordered: true} }

func collect(opts []Option) (options, error) {
	o := options{baud: DefaultBaud, mtu: DefaultMTU}
	for _, f := range opts {
		f(&o)
	}
	switch {
	case o.mtu < 20 || o.mtu > 65535:
		return o, fmt.Errorf("link/serial: packet size %d outside 20..65535: %w", o.mtu, link.ErrInvalidArgument)
	case o.baud <= 0:
		return o, fmt.Errorf("link/serial: baud rate %d: %w", o.baud, link.ErrInvalidArgument)
	}
	return o, transport.Check(facts(o.mtu), o.require)
}

// Connect opens the tty at path raw and non-blocking, 8N1, and owns it: Close
// closes it. It returns when the port is open, not when the session is open;
// ctx covers the opening only.
func Connect(ctx context.Context, path string, cfg link.Config, opts ...Option) (link.Link, error) {
	o, err := collect(opts)
	if err != nil {
		return nil, err
	}
	if cerr := ctx.Err(); cerr != nil {
		return nil, cerr
	}
	t, err := openPort(path, o)
	if err != nil {
		return nil, err
	}
	return link.Start(t, cfg, link.Owned)
}

// Use borrows an open tty. It never changes its flags, speed or modes, and never
// closes it; the caller has set the line up. While the link lives the link owns
// the read side of the file: do not read it elsewhere. A descriptor that is
// blocking can make Send wait for the line, and Close cannot end that wait.
func Use(tty *os.File, cfg link.Config, opts ...Option) (link.Link, error) {
	o, err := collect(opts)
	if err != nil {
		return nil, err
	}
	if tty == nil {
		return nil, fmt.Errorf("link/serial: no tty: %w", link.ErrInvalidArgument)
	}
	t, err := usePort(tty, o)
	if err != nil {
		return nil, err
	}
	// The port is the link's own wrapper: closing it ends its reader and leaves
	// the borrowed file as it was (see port.Close), so the link owns it.
	return link.Start(t, cfg, link.Owned)
}
