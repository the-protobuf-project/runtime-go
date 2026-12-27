//go:build darwin || linux

package serial

// setRaw puts the descriptor in raw mode at the given speed with termios. Its
// body, in work package D, imports golang.org/x/sys/unix (v0.50.0 is in the
// module cache): unix.Termios, IoctlGetTermios and IoctlSetTermios, and on
// macOS IOSSIOSPEED for a speed that is not a standard one.
func setRaw(fd int, baud int) error { return ErrNotImplemented }
