// Package memory is the Link transport over two ends of a wire in one process: the
// test pair of spec.md section 4.5, and the way to run two links against each
// other without a socket.
//
// The wire states the facts it was made with (boundaries by default) and can
// spoil what it carries: drop, repeat, reorder, delay and corrupt, drawn from a
// seed, so that a test of 10,000 messages over a bad link is replayable.
//
//	w := memory.NewWire(memory.WithImpairment(memory.Mild(7)))
//	a, _ := memory.Connect(ctx, w.A(), cfg)   // takes end A: closing the link closes it
//	b, _ := memory.Use(w.B(), cfg)            // borrows end B
package memory
