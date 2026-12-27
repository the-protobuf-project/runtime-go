//go:build darwin || (linux && !ppc && !ppc64 && !ppc64le)

package serial

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// openPort opens the tty raw and non-blocking and owns it.
func openPort(path string, o options) (transport.Transport, error) {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_NOCTTY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	if rerr := setRaw(fd, o.baud, o.hwflow); rerr != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("link/serial: %s: %w", path, rerr)
	}
	_ = unix.IoctlSetInt(fd, unix.TIOCEXCL, 0) // keep other programs off the line; a pty may refuse
	p, err := newPort(fd, nil, o.mtu)
	if err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	return p, nil
}

// usePort borrows the descriptor of an open tty without changing it.
func usePort(tty *os.File, o options) (transport.Transport, error) {
	rc, err := tty.SyscallConn()
	if err != nil {
		return nil, fmt.Errorf("link/serial: %w: %w", link.ErrInvalidArgument, err)
	}
	fd := -1
	if err := rc.Control(func(f uintptr) { fd = int(f) }); err != nil || fd < 0 {
		return nil, fmt.Errorf("link/serial: the file is closed: %w", link.ErrInvalidArgument)
	}
	if _, err := unix.IoctlGetTermios(fd, ioctlGetTermios); err != nil {
		return nil, fmt.Errorf("link/serial: not a tty: %w: %w", link.ErrInvalidArgument, err)
	}
	return newPort(fd, tty, o.mtu)
}

// setRaw puts the descriptor in raw mode, 8N1, at the given speed with termios:
// no echo, no line editing, no signals, no translation of bytes, no flow
// control unless hwflow, the receiver on and the modem lines ignored.
func setRaw(fd int, baud int, hwflow bool) error {
	t, err := unix.IoctlGetTermios(fd, ioctlGetTermios)
	if err != nil {
		return err
	}
	t.Iflag &^= unix.IGNBRK | unix.BRKINT | unix.PARMRK | unix.ISTRIP | unix.INLCR | unix.IGNCR | unix.ICRNL |
		unix.IXON | unix.IXOFF | unix.IXANY | unix.INPCK
	t.Oflag &^= unix.OPOST
	t.Lflag &^= unix.ECHO | unix.ECHOE | unix.ECHOK | unix.ECHONL | unix.ICANON | unix.ISIG | unix.IEXTEN
	t.Cflag &^= unix.CSIZE | unix.PARENB | unix.CSTOPB | unix.CRTSCTS
	t.Cflag |= unix.CS8 | unix.CREAD | unix.CLOCAL
	if hwflow {
		t.Cflag |= unix.CRTSCTS
	}
	t.Cc[unix.VMIN], t.Cc[unix.VTIME] = 1, 0
	return setSpeed(fd, t, baud)
}
