package drivers

import (
	"context"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// OpenMemory joins two links in one process by a new memory wire with all four facts and the unit size given: a new
// session each time. Closing the host end closes the wire.
func OpenMemory(unit int, hostCfg, devCfg link.Config) (host, device *End, err error) {
	w := memory.NewWire(memory.WithFacts(transport.Facts{MTU: unit, Boundaries: true, Integrity: true, Ordered: true, Reliable: true}))
	device, err = start(w.B(), devCfg)
	if err != nil {
		_ = w.Close()
		return nil, nil, err
	}
	host, err = start(w.A(), hostCfg, func() { device.Close(); _ = w.Close() })
	if err != nil {
		device.Close()
		_ = w.Close()
		return nil, nil, err
	}
	return host, device, nil
}

// WaitOpen waits until the session of l is open or ctx ends.
func WaitOpen(ctx context.Context, e *End) error { return e.Link.WaitOpen(ctx) }
