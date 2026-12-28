package can

import (
	"fmt"
	"strconv"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/serial"
)

// OpenSlcan opens the serial line at path (the options of package serial: speed, flow control), starts the adapter at
// the nominal bit rate in bit/s and returns the port. The serial speed is not the bit rate of the bus.
func OpenSlcan(path string, bitRate int, opts ...serial.Option) (*Slcan, error) {
	if _, ok := slcanRates[bitRate]; !ok {
		return nil, fmt.Errorf("link/can: slcan has no bit rate of %d: %w", bitRate, link.ErrInvalidArgument)
	}
	tr, err := serial.OpenBytes(path, opts...)
	if err != nil {
		return nil, err
	}
	return NewSlcan(tr, bitRate)
}

// openSlcan opens "path[@baud]" for [Connect]: the part after @ is the speed of the serial line, 115200 by default.
func openSlcan(rest string, o options) (Port, error) {
	path, baud := rest, 0
	for i := len(rest) - 1; i > 0; i-- {
		if rest[i] == '@' {
			n, err := strconv.Atoi(rest[i+1:])
			if err != nil {
				return nil, fmt.Errorf("link/can: slcan speed %q: %w", rest[i+1:], link.ErrInvalidArgument)
			}
			path, baud = rest[:i], n
			break
		}
	}
	rate := o.bitRate
	if rate == 0 {
		rate = 500000
	}
	var so []serial.Option
	if baud != 0 {
		so = append(so, serial.WithBaud(baud))
	}
	return OpenSlcan(path, rate, so...)
}
