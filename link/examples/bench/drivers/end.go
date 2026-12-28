// Package drivers opens the two ends of a Link pair over each transport of the benchmarks (docs/benchmarks-transports.md,
// section 1 of the link repository): memory, udp, serial on a pseudo-terminal, mqtt through a broker, and CAN frames in UDP datagrams.
// Where the driver gives the transport as a value, the end counts the bytes and the units that Link hands to it.
package drivers

import (
	"context"
	"sync/atomic"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// Counting wraps a transport and counts what Link hands to Send: units and bytes, as the transport receives them (framed, with
// the trailer), before any header of the stack below. A unit counts when Send is called, not when it returns.
type Counting struct {
	transport.Transport
	bytes, units atomic.Int64
}

// Send counts the unit and passes it on.
func (c *Counting) Send(ctx context.Context, unit []byte) error {
	c.units.Add(1)
	c.bytes.Add(int64(len(unit)))
	return c.Transport.Send(ctx, unit)
}

// End is one end of a link, with the link, the count of its transport when there is one, and what to close after it.
type End struct {
	// Link is the open link of this end.
	Link  link.Link
	count *Counting
	after []func()
}

// Snap returns the counts of this end since it began: the counters of the core and, when the transport is counted,
// its bytes and units. Without a counted transport the units are the packets that the core sent (PACKETS_OUT) and the bytes are unknown.
func (e *End) Snap() runner.Snapshot {
	c := e.Link.Counters()
	s := runner.Snapshot{Retransmits: int64(c[core.Retransmits]), WouldBlock: int64(c[core.WouldBlock]), SessionsLost: int64(c[core.SessionsLost])}
	for _, k := range []core.Counter{core.RefusedNotOpen, core.RefusedUnknownID, core.RefusedUnsupported, core.RefusedNoHandler,
		core.RefusedMalformed, core.RefusedTooLarge, core.RefusedBusy} {
		s.Refused += int64(c[k])
	}
	s.TxUnits, s.UnitsKnown = int64(c[core.PacketsOut]), true
	if e.count != nil {
		s.TxBytes, s.TxUnits, s.TxKnown = e.count.bytes.Load(), e.count.units.Load(), true
	}
	return s
}

// Add returns the sum of two snapshots, for one process that holds both ends. The bytes are known when both are.
func Add(a, b runner.Snapshot) runner.Snapshot {
	return runner.Snapshot{Retransmits: a.Retransmits + b.Retransmits, WouldBlock: a.WouldBlock + b.WouldBlock,
		SessionsLost: a.SessionsLost + b.SessionsLost, Refused: a.Refused + b.Refused,
		TxBytes: a.TxBytes + b.TxBytes, TxUnits: a.TxUnits + b.TxUnits, TxKnown: a.TxKnown && b.TxKnown, UnitsKnown: a.UnitsKnown && b.UnitsKnown}
}

// Close closes the link and then what the end opened around it.
func (e *End) Close() {
	_ = e.Link.Close()
	for _, f := range e.after {
		f()
	}
}

// start puts a counting wrapper round t and starts the link on it; the link owns t.
func start(t transport.Transport, cfg link.Config, after ...func()) (*End, error) {
	c := &Counting{Transport: t}
	l, err := link.Start(c, cfg, link.Owned)
	if err != nil {
		_ = t.Close()
		return nil, err
	}
	return &End{Link: l, count: c, after: after}, nil
}

// Opener opens one end of a link with a configuration; a host opens a fresh session each time it is called.
type Opener func(ctx context.Context, cfg link.Config) (*End, error)
