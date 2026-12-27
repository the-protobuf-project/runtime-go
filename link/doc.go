// Package link is the Go runtime of Link, a small message link between a device
// and anything else: packets HELLO, DATA, ACK and SEALED, channels, acknowledged
// and best-effort messages, calls with deadlines and cancel, and streaming with
// credit. It is written in pure Go from spec.md, for backend programs on macOS
// and Linux that talk to devices, and passes the same test vectors as the C,
// C++ and Kotlin runtimes.
//
// A transport package opens a link and returns the contract type, [Link]:
// Connect dials and owns what it opened, Use borrows what the caller has.
//
//	l, err := udp.Connect(ctx, "192.0.2.7:4000", link.NewConfig())
//	if err != nil { return err }
//	defer l.Close()
//	if err := l.WaitOpen(ctx); err != nil { return err }
//
//	readings, _ := link.Subscribe[[]byte](ctx, l, link.Topic{ID: 32, Channel: 1})
//	for r := range readings { fmt.Println(string(r)) }
//
//	interval := link.Method{ID: 33, Channel: 2, Deadline: 2 * time.Second}
//	got, err := link.Call[[]byte, []byte](ctx, l, interval, []byte("2000"))
//
// The examples of this package are compiled with its tests; the ones that use a
// wire in memory run, and their output is checked.
//
// # Lifetime
//
// The context of Connect covers dialing only. A link lives until Close, or until
// its transport fails for good. The context of a call covers that call: its
// deadline becomes the deadline_ms of the REQUEST and its cancel sends a CANCEL.
// [Subscribe] returns a channel closed when its context ends, as runtime-go's
// streams does.
//
// # Layers
//
// Package core is the state machine and owns no goroutine. This package is the
// goroutine layer on top of it: one owner goroutine per link, calls that wait
// for credit or a free slot instead of returning WOULD_BLOCK, typed topics and
// methods over a [Codec], and errors that answer errors.Is. Transports live in
// their own packages: memory, udp, serial, bluetooth and can.
package link
