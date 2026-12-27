package udp_test

import (
	"context"
	"net"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/udp"
)

// A device talks to a backend at a fixed address and owns its socket.
func ExampleConnect() {
	ctx := context.Background()
	l, err := udp.Connect(ctx, "192.0.2.7:4000", link.NewConfig(), udp.WithLocal(":4001"), udp.WithMTU(512))
	if err != nil {
		return
	}
	_ = l.Close()
}

// A program that made its own socket lends it to Link and keeps it.
func ExampleUse() {
	var d net.Dialer
	conn, err := d.DialContext(context.Background(), "udp", "192.0.2.7:4000")
	if err != nil {
		return
	}
	defer conn.Close()
	l, err := udp.Use(conn, link.NewConfig())
	if err != nil {
		return
	}
	_ = l.Close()
}

// A backend that devices send to gets one link for each device.
func ExampleListen() {
	ctx := context.Background()
	ln, err := udp.Listen(ctx, ":4000", link.NewConfig())
	if err != nil {
		return
	}
	defer ln.Close()
	for {
		dev, from, err := ln.AcceptFrom(ctx)
		if err != nil {
			return
		}
		go func() {
			defer dev.Close()
			_ = from // serve the device at this address
		}()
	}
}
