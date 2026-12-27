//go:build !darwin && !(linux && !ppc && !ppc64 && !ppc64le)

package serial

import (
	"os"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// openPort is not available: the serial transport is for macOS and Linux.
func openPort(path string, o options) (transport.Transport, error) { return nil, ErrNotImplemented }

// usePort is not available: the serial transport is for macOS and Linux.
func usePort(tty *os.File, o options) (transport.Transport, error) { return nil, ErrNotImplemented }
