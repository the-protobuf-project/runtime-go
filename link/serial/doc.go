// Package serial is the Link transport over a serial line: a UART, a USB CDC
// device or a pty, on macOS and Linux (spec.md section 4.5).
//
// The line is a byte stream that keeps its order and promises nothing else, so
// Link adds the COBS frame, the CRC trailer, progress ACKs and the fragment
// window. Connect opens the tty raw and non-blocking and owns it; Use borrows an
// open descriptor. The only dependency is golang.org/x/sys/unix for termios.
//
//	l, err := serial.Connect(ctx, "/dev/cu.usbmodem1101", cfg, serial.WithBaud(115200))
package serial
