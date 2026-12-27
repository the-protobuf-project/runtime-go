// Package udp is the Link transport over UDP datagrams: one packet per datagram,
// a CRC trailer added by Link, progress ACKs and a unit of 24 to 1400 bytes
// (spec.md section 4.5).
//
// Connect binds a socket, fixes the peer and owns the socket. Use borrows a
// socket the caller connected. Listen is for a backend that devices send to: it
// binds one port and gives one link for each device address that speaks to it.
//
//	l, err := udp.Connect(ctx, "192.0.2.7:4000", cfg, udp.WithLocal(":4001"))
//
//	ln, _ := udp.Listen(ctx, ":4000", cfg)
//	for { dev, err := ln.Accept(ctx); go serve(dev) }
//
// # Facts
//
// A UDP binding states whole datagrams (boundaries) and nothing else: the
// checksum of UDP is weak, units may arrive in another order, and units may be
// lost. Link therefore adds the CRC trailer, the progress ACKs and the fragment
// window, and a caller that requires Ordered or Reliable is refused with a
// [transport.MissingError]. The unit size is [WithMTU], 24 to 1400, 1400 by
// default; both ends are configured alike.
//
// # The socket
//
// One goroutine reads the socket and hands each datagram on as one event; a
// datagram longer than the unit size is dropped, as is a unit that no one reads
// in time (UDP may). An ICMP refusal from a peer that is not listening yet is
// not an error: the unit is lost, and Link repeats it. Close ends the reader at
// once, with a read deadline in the past, so that a borrowed socket is never
// closed: it is left usable, with no read deadline. While a link lives on a
// borrowed socket it owns the read side of it.
//
// # Listen
//
// A device is known by its address and port. Its first datagram makes a link;
// closing that link frees the address, so that the next datagram of the device
// makes a new one. At most 16 new addresses wait for Accept; a datagram of a
// further new address is dropped and the device sends again. Each device has a
// queue of 64 datagrams; more are lost, which UDP allows.
//
// [transport.MissingError]: github.com/the-protobuf-project/runtime-go/link/transport.MissingError
package udp
