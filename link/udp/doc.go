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
package udp
