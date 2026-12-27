package serial

import "golang.org/x/sys/unix"

// The requests of termios on macOS.
const (
	ioctlGetTermios = unix.TIOCGETA
	ioctlSetFlush   = unix.TIOCSETAF
	// iossiospeed is IOSSIOSPEED of <IOKit/serial/ioss.h>, _IOW('T', 2, speed_t):
	// x/sys does not name it. It takes a pointer to a speed_t of 8 bytes.
	iossiospeed = 0x80085402
)

// standard are the speeds that termios holds as a number on macOS.
var standard = map[int]bool{50: true, 75: true, 110: true, 134: true, 150: true, 200: true, 300: true, 600: true,
	1200: true, 1800: true, 2400: true, 4800: true, 7200: true, 9600: true, 14400: true, 19200: true,
	28800: true, 38400: true, 57600: true, 76800: true, 115200: true, 230400: true}

// setSpeed sets the termios and the speed. A standard speed is a field of
// termios; any other is set after it by IOSSIOSPEED, which the driver may refuse.
func setSpeed(fd int, t *unix.Termios, baud int) error {
	speed := uint64(baud)
	if !standard[baud] {
		speed = 9600
	}
	t.Ispeed, t.Ospeed = speed, speed
	if err := unix.IoctlSetTermios(fd, ioctlSetFlush, t); err != nil {
		return err
	}
	if standard[baud] {
		return nil
	}
	// The kernel reads the first 8 bytes of the argument as a speed_t. A Termios
	// is bigger and starts with a uint64, so its first field carries the speed
	// without any unsafe pointer.
	return unix.IoctlSetTermios(fd, iossiospeed, &unix.Termios{Iflag: uint64(baud)})
}
