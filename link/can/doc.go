// Package can is the Link transport over a CAN bus (spec.md section 4.8, api.md section
// 7.4): one link between two nodes of one bus, one unit for each ISO-TP message, classic CAN
// or CAN FD frames, with Link's own ISO-TP engine ([isotp]) over a frame port ([Port]).
//
//	l, err := can.Connect(ctx, "can0", cfg, can.WithIDs(0x120, 0x121))        // SocketCAN, Linux
//	l, err := can.Use(port, cfg, can.WithFixed(0x12, 0x34, 6, 6), can.WithFD(true)) // a port you made
//
// # Facts
//
// The binding states Boundaries and Ordered and neither Integrity nor Reliable: Link adds
// the CRC trailer (4 bytes in every unit), the progress ACKs and the fragment window, and a caller that
// requires Integrity or Reliable is refused by name. The unit is the packet and its trailer (U, 24 to
// 65535, 244 by default); a unit of 4096 bytes or more uses the escape of the first frame.
//
// # Ports and the engine
//
// A [Port] is a controller, a socket, an adapter or a simulated node. A [Driver] joins one port to
// one engine and has no goroutine; a [Transport] runs it on one. A port serves one link: two links on one
// bus are two ports with identifiers of their own. Every setting has a range (spec.md 4.8) and a setting
// out of it is [link.ErrInvalidArgument] before anything is opened.
//
// # Down and up
//
// Bus-off and stopped are transport down: the engine drops what it holds, the session is lost with
// TRANSPORT_DOWN, and nothing of it is sent again. When the controller is back (by itself, or asked by the
// binding after 1 s, doubling to 60 s at each bus-off that follows with no frame of the peer between) the
// transport is up with a new session. Error passive does not take the transport down; it is counted
// and told ([WithOnNote]).
//
// # Not run
//
// Only the simulated bus (package sim) and a loopback of UDP datagrams have carried frames of this package.
// The SocketCAN port and the slcan port are source that has never touched an interface or an adapter.
package can
