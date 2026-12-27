// Package transport defines what Link needs of everything under it: BLE GATT, a
// serial port, UDP, CAN, a test pair.
//
// A transport states the facts of spec.md section 4.2, sends units and delivers
// what arrives together with its up, down and unit-size events in ONE ordered
// stream, because separate channels cannot keep their order. Link never calls
// a transport from inside the core: a single goroutine of the link moves units
// between the two. A transport lives in its own package, so that a program that
// uses a serial line does not link Bluetooth.
//
//	type Transport interface {
//	    Facts() Facts
//	    Events() <-chan Event
//	    Send(ctx context.Context, unit []byte) error
//	    Close() error
//	}
package transport
