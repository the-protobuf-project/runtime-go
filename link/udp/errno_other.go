//go:build !windows

package udp

import (
	"errors"
	"syscall"
)

// refused reports the error of a connected UDP socket after an ICMP port
// unreachable: the peer is not listening yet, which for Link is a lost unit.
func refused(err error) bool { return errors.Is(err, syscall.ECONNREFUSED) }

// tooLong is for Windows only: elsewhere a datagram above the buffer is cut, with no error.
func tooLong(error) bool { return false }
