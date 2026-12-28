package drivers

import (
	"context"
	"os"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/serial"
)

// SerialHost returns the opener of the host end over the tty at path (the slave of a pseudo-terminal): raw mode, no baud limit
// that a pty has, and the unit size as the MTU. The transport is counted.
func SerialHost(path string, unit int) Opener {
	return func(_ context.Context, cfg link.Config) (*End, error) {
		t, err := serial.OpenBytes(path, serial.WithMTU(unit))
		if err != nil {
			return nil, err
		}
		return start(t, cfg)
	}
}

// SerialDevice returns the opener of the device end over an open tty, the master of a pseudo-terminal that the caller holds:
// the link borrows it and never closes it. The transport is counted.
func SerialDevice(tty *os.File, unit int) Opener {
	return func(_ context.Context, cfg link.Config) (*End, error) {
		t, err := serial.UseBytes(tty, serial.WithMTU(unit))
		if err != nil {
			return nil, err
		}
		return start(t, cfg)
	}
}
