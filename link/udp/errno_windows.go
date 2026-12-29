package udp

import (
	"errors"

	"golang.org/x/sys/windows"
)

// refused reports the error of a UDP socket after an ICMP message: the peer is not listening yet, which for Link is a
// lost unit. Windows reports a port unreachable as a reset (WSAECONNRESET), and an expired time to live as WSAENETRESET.
func refused(err error) bool {
	return errors.Is(err, windows.WSAECONNRESET) || errors.Is(err, windows.WSAENETRESET) || errors.Is(err, windows.WSAECONNREFUSED)
}

// tooLong reports a datagram above the buffer of the read: Windows cuts it and says so with an error.
func tooLong(err error) bool { return errors.Is(err, windows.WSAEMSGSIZE) }
