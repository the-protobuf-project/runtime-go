//go:build linux && !ppc && !ppc64 && !ppc64le

package serial

import (
	"strconv"
	"testing"

	"golang.org/x/sys/unix"
)

// openPty opens a pseudo-terminal pair with posix_openpt, grantpt and unlockpt
// done by hand (/dev/ptmx, TIOCSPTLCK, TIOCGPTN): it returns the descriptor of
// the master, non-blocking, and the path of the slave.
func openPty(t *testing.T) (master int, slave string) {
	t.Helper()
	fd, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Skipf("no /dev/ptmx: %v", err)
	}
	if err := unix.IoctlSetPointerInt(fd, unix.TIOCSPTLCK, 0); err != nil {
		t.Fatal(err)
	}
	n, err := unix.IoctlGetInt(fd, unix.TIOCGPTN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { unix.Close(fd) })
	return fd, "/dev/pts/" + strconv.Itoa(n)
}

// speedOf returns the output speed of a termios2 as a number.
func speedOf(t *unix.Termios) int { return int(t.Ospeed) }
