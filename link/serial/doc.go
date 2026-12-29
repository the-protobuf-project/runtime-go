// Package serial is the Link transport over a serial line: a UART, a USB CDC
// device or a pty, on macOS, Linux and Windows (spec.md section 4.5).
//
// The line is a byte stream that keeps its order and promises nothing else, so
// Link adds the COBS frame, the CRC trailer, progress ACKs and the fragment
// window: the transport states Ordered only, and carries raw bytes. Connect
// opens the tty raw and non-blocking and owns it; Use borrows an open file. The
// only dependency is golang.org/x/sys, for termios and for the calls of Windows.
//
//	l, err := serial.Connect(ctx, "/dev/cu.usbmodem1101", cfg, serial.WithBaud(115200))
//
// # The line
//
// Connect opens with O_NOCTTY and O_NONBLOCK and sets raw mode with termios: no
// echo, no line editing, no signals, no translation of any byte (a frame holds
// every value from 0 to 255), 8 data bits, no parity, one stop bit, no flow
// control unless [WithRTSCTS], the receiver on and the modem lines ignored. The
// default speed is 115200. A speed that is a constant of the kernel is set in
// termios; any other is set with IOSSIOSPEED on macOS and with BOTHER (termios2)
// on Linux, and the driver may refuse it: the error is returned by name, with
// the errno. The packet size is [WithMTU], 128 by default; it counts packet
// bytes, not the frame.
//
// # Waiting
//
// One goroutine reads the line and Send writes it. Both wait with select (macOS,
// where the system's poll is not for devices) or poll (Linux) on the descriptor
// and on a pipe that Close writes to, so Close ends a blocked read or write at
// once and never closes a descriptor that is in use. The runtime's network poller
// is not used: kqueue does not serve every tty on macOS. A write that the line
// does not take waits, and Send gives up when its context ends. Units of
// several senders are never mixed. A hang-up (the other end of a pty, an adapter
// pulled out) is a Down event with the reason, after which the Events channel is
// closed.
//
// # Use
//
// Use takes a file the caller has opened and set up: it never changes its
// flags, speed or modes, and Close leaves it as it was. The link owns the read
// side while it lives. A descriptor that is blocking can hold Send in the
// kernel, where Close cannot reach it.
//
// # Platforms
//
// macOS, Windows, and Linux except PowerPC. Elsewhere Connect and Use return
// [ErrNotImplemented]; the package still compiles.
//
// On Windows the path is the name of the port, "COM3". It is opened for this program
// alone, with overlapped calls, and DTR and RTS are on. Use takes a file whose handle was
// opened with FILE_FLAG_OVERLAPPED and refuses another, because a read that waits on it
// would hold back every write; os.OpenFile does not open one like that. The Windows code
// is compiled and has tests over a named pipe; it has not run with a real port.
package serial
