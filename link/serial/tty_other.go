//go:build !darwin && !linux

package serial

// setRaw is not available: the serial transport is for macOS and Linux.
func setRaw(fd int, baud int) error { return ErrNotImplemented }
