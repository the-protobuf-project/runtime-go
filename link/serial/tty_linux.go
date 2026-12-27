//go:build linux && !ppc && !ppc64 && !ppc64le

package serial

import "golang.org/x/sys/unix"

// The requests of termios on Linux: those of struct termios2, which has the same
// layout as the Termios of x/sys on every architecture but PowerPC, and carries
// the speed as a number (BOTHER).
const (
	ioctlGetTermios = unix.TCGETS2
	ioctlSetFlush   = unix.TCSETSF2
)

// standard maps the speeds that have a constant (BOTHER is not needed) to it.
var standard = map[int]uint32{50: unix.B50, 75: unix.B75, 110: unix.B110, 134: unix.B134, 150: unix.B150,
	200: unix.B200, 300: unix.B300, 600: unix.B600, 1200: unix.B1200, 1800: unix.B1800, 2400: unix.B2400,
	4800: unix.B4800, 9600: unix.B9600, 19200: unix.B19200, 38400: unix.B38400, 57600: unix.B57600,
	115200: unix.B115200, 230400: unix.B230400, 460800: unix.B460800, 500000: unix.B500000,
	576000: unix.B576000, 921600: unix.B921600, 1000000: unix.B1000000, 1152000: unix.B1152000,
	1500000: unix.B1500000, 2000000: unix.B2000000, 2500000: unix.B2500000, 3000000: unix.B3000000,
	3500000: unix.B3500000, 4000000: unix.B4000000}

// setSpeed sets the termios and the speed, the same for input and output: the
// constant of a standard speed, BOTHER and the number for any other.
func setSpeed(fd int, t *unix.Termios, baud int) error {
	code, ok := standard[baud]
	if !ok {
		code = unix.BOTHER
	}
	t.Cflag &^= unix.CBAUD | unix.CBAUD<<unix.IBSHIFT // an input speed of 0 means the output speed
	t.Cflag |= code
	t.Ispeed, t.Ospeed = uint32(baud), uint32(baud)
	return unix.IoctlSetTermios(fd, ioctlSetFlush, t)
}
