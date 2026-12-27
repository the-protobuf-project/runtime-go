package memory_test

import (
	"context"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// Two links over a mild bad wire. A starts as the owner of its end, B borrows its end.
func ExampleConnect() {
	ctx := context.Background()
	w := memory.NewWire(memory.WithImpairment(memory.Mild(7)))
	defer w.Close()
	cfg := link.NewConfig()
	a, err := memory.Connect(ctx, w.A(), cfg)
	if err != nil {
		return
	}
	defer a.Close()
	b, err := memory.Use(w.B(), cfg)
	if err != nil {
		return
	}
	defer b.Close()
}

// A test that has no link drives the ends as transports: the wire loses nothing
// here and the delay follows the manual clock.
func ExampleWire() {
	w := memory.NewWire(memory.WithManualTime())
	defer w.Close()
	_ = w.A().Send(context.Background(), []byte("unit"))
	for ev := range w.B().Events() {
		if ev.Kind == transport.Received {
			break
		}
	}
}

// A wire that loses units cannot satisfy a caller who requires them all.
func ExampleWithRequire() {
	w := memory.NewWire(memory.WithImpairment(memory.Harsh(1)))
	defer w.Close()
	_, err := memory.Use(w.A(), link.NewConfig(), memory.WithRequire(transport.Reliable))
	_ = err // a *transport.MissingError
}
