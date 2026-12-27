// Package can is the Link transport over a CAN bus: SocketCAN on Linux and a USB
// adapter on macOS.
//
// CAN FD carries a 64-byte unit directly (spec.md section 4.5: boundaries,
// integrity and order, but not reliable). Classic CAN has 8-byte frames, below the
// 20-byte minimum, and needs ISO-TP. On Linux the socket is AF_CAN through
// golang.org/x/sys/unix, with no library; on macOS the adapter speaks SLCAN over
// a serial port, so it reuses the serial line. The section of spec.md that fixes
// the CAN identifiers is still to be written: this package waits for it.
//
//	l, err := can.Connect(ctx, "can0", cfg, can.WithIDs(0x120, 0x121))
package can
