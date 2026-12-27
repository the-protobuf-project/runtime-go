package serial

import (
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

// openPty opens a pseudo-terminal pair with posix_openpt, grantpt and unlockpt
// done by hand (ptmx, TIOCPTYGRANT, TIOCPTYUNLK, TIOCPTYGNAME): it returns the
// descriptor of the master, non-blocking, and the path of the slave.
func openPty(t *testing.T) (master int, slave string) {
	t.Helper()
	fd, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Skipf("no /dev/ptmx: %v", err)
	}
	if err := unix.IoctlSetInt(fd, unix.TIOCPTYGRANT, 0); err != nil {
		t.Fatal(err)
	}
	if err := unix.IoctlSetInt(fd, unix.TIOCPTYUNLK, 0); err != nil {
		t.Fatal(err)
	}
	var name [128]byte
	// x/sys has no wrapper that returns the name of TIOCPTYGNAME: a raw ioctl it is.
	//nolint:staticcheck
	if _, _, e := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), unix.TIOCPTYGNAME, uintptr(unsafe.Pointer(&name[0]))); e != 0 {
		t.Fatal(e)
	}
	n := 0
	for n < len(name) && name[n] != 0 {
		n++
	}
	t.Cleanup(func() { unix.Close(fd) })
	return fd, string(name[:n])
}

// speedOf returns the output speed of a termios as a number.
func speedOf(t *unix.Termios) int { return int(t.Ospeed) }
