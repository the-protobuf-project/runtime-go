//go:build linux && !ppc && !ppc64 && !ppc64le

package serial

import (
	"errors"
	"time"

	"golang.org/x/sys/unix"
)

// waitFd blocks until fd is readable (or writable, when write is set), the wake
// pipe is readable, or the timeout passes (negative: no timeout). A hang-up or
// an error on fd counts as ready: the next read or write reports it.
func waitFd(fd, wake int, write bool, timeout time.Duration) (ready, woken bool, err error) {
	events := int16(unix.POLLIN)
	if write {
		events = unix.POLLOUT
	}
	ms := -1
	if timeout >= 0 {
		ms = int((timeout + time.Millisecond - 1) / time.Millisecond)
	}
	fds := []unix.PollFd{{Fd: int32(fd), Events: events}, {Fd: int32(wake), Events: unix.POLLIN}}
	for {
		n, err := unix.Poll(fds, ms)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return false, false, err
		}
		if n == 0 {
			return false, false, nil
		}
		if fds[1].Revents != 0 {
			return false, true, nil
		}
		if fds[0].Revents&unix.POLLNVAL != 0 {
			return false, false, unix.EBADF
		}
		return fds[0].Revents != 0, false, nil
	}
}
