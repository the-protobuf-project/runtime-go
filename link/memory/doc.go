// Package memory is the Link transport over two ends of a wire in one process: the
// test pair of spec.md section 4.5, and the way to run two links against each
// other without a socket.
//
// The wire states the facts it was made with (boundaries, integrity, ordered and
// reliable with a unit of 244 bytes by default) and can spoil what it carries:
// drop, repeat, reorder, delay and corrupt, drawn from a seed with the generator
// of the bad link of the C runtime, so that a test of 10,000 messages over a bad
// link is replayable. An impairment lowers the facts it breaks, so the core adds
// the CRC, the progress ACKs and the fragment window on its own.
//
//	w := memory.NewWire(memory.WithImpairment(memory.Mild(7)))
//	a, _ := memory.Connect(ctx, w.A(), cfg)   // takes end A: closing the link closes it
//	b, _ := memory.Use(w.B(), cfg)            // borrows end B
//
// # Time
//
// A delay and the hold of a reorder follow the clock by default. [WithManualTime]
// puts them under [Wire.Advance], so that a test replays exactly and never sleeps.
// Without delay and reorder the wire needs no clock: the fates of a unit are
// decided when it is sent, and a unit that is not delayed arrives at once.
//
// # Ends as transports
//
// An [End] is a [transport.Transport]. A test of another package, or of a
// program's own use of [link.Start], takes the events of one end by hand and
// sends from the other. [Wire.Cut] and [Wire.Restore] end and start the
// connection (a Down, then an Up on the same channel), [Wire.SetUnitSize] sends
// a UnitSize event, and closing an end ends the wire for the other end. The
// events of an end wait in an unbounded queue: a slow reader loses nothing. Call
// [Wire.Close] at the end of a test: it ends the goroutine of each end that was
// read.
//
// [link.Start]: github.com/the-protobuf-project/runtime-go/link.Start
// [transport.Transport]: github.com/the-protobuf-project/runtime-go/link/transport.Transport
package memory
