package serial

import (
	"fmt"
	"os"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// OpenBytes opens the tty at path like [Connect] (raw, non-blocking, 8N1, [WithBaud] and [WithRTSCTS]) and returns the
// line itself as a [transport.Transport] of bytes: Up, then Received for each chunk read, then Down if the line
// failed; Send writes the bytes it is given, all of them, with no frame and no trailer. It is for a protocol that
// has its own framing over a serial line (the text protocol of a USB CAN adapter in package can). The options
// WithMTU and WithRequire have no meaning here. Close closes the tty.
func OpenBytes(path string, opts ...Option) (transport.Transport, error) {
	o, err := collect(opts)
	if err != nil {
		return nil, err
	}
	return openPort(path, o)
}

// UseBytes is [OpenBytes] over a tty that the caller opened and set up: it changes nothing and never closes it.
func UseBytes(tty *os.File, opts ...Option) (transport.Transport, error) {
	o, err := collect(opts)
	if err != nil {
		return nil, err
	}
	if tty == nil {
		return nil, fmt.Errorf("link/serial: no tty: %w", link.ErrInvalidArgument)
	}
	return usePort(tty, o)
}
