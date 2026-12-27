package serial

import (
	"errors"
	"time"

	"golang.org/x/sys/unix"
)

// fdSetSize is FD_SETSIZE of macOS: select cannot watch a descriptor above it.
// (poll is not used: the man page of macOS says it does not support devices.)
const fdSetSize = 1024

// waitFd blocks until fd is readable (or writable, when write is set), the wake
// pipe is readable, or the timeout passes (negative: no timeout). A hang-up or
// an error on fd counts as ready: the next read or write reports it.
func waitFd(fd, wake int, write bool, timeout time.Duration) (ready, woken bool, err error) {
	if fd >= fdSetSize || wake >= fdSetSize {
		return false, false, unix.EMFILE
	}
	for {
		var r, w unix.FdSet
		r.Set(wake)
		if write {
			w.Set(fd)
		} else {
			r.Set(fd)
		}
		var tv *unix.Timeval
		if timeout >= 0 {
			v := unix.NsecToTimeval(int64(timeout))
			tv = &v
		}
		n, err := unix.Select(max(fd, wake)+1, &r, &w, nil, tv)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return false, false, err
		}
		switch {
		case n == 0:
			return false, false, nil
		case r.IsSet(wake):
			return false, true, nil
		}
		return r.IsSet(fd) || w.IsSet(fd), false, nil
	}
}
