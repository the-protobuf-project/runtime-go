// Package runner measures one cell of the benchmarks: the warm-up, the pilot, the runs, the
// validity checks and the entry of the result file (docs/benchmarks-method.md and
// benchmarks-transports.md, sections 4 and 5, of the link repository). It knows nothing of
// Link: a cell brings a function that opens a fresh session and an operation to time.
package runner

import (
	"context"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
)

// Op is one measured operation: a whole call, or a whole stream call. It checks the reply
// itself and returns an error when the reply is not what the case requires. first is the time from the start of
// the operation to the first item, for a server stream, else 0.
type Op func(ctx context.Context) (first time.Duration, err error)

// Snapshot holds the counts of one session since it began, for both ends when one process
// has both. The units are those that Link handed to the transport, or the packets that the core sent when the
// transport is not counted. TxKnown is false when no byte count exists for the transport (the entry then says null).
type Snapshot struct {
	Retransmits, WouldBlock, SessionsLost, Refused int64
	TxBytes, TxUnits                               int64
	TxKnown                                        bool
}

// Session is one open session of a cell: the operation, the counts and the way to end it.
type Session struct {
	Op    Op
	Snap  func() Snapshot
	Close func()
}

// Cell is one thing to measure. Entry carries the identity fields (case, layer, transport, label, sizes,
// in-flight, variant, runtimes); the runner fills in the rest.
type Cell struct {
	Entry report.Entry
	// Open makes a fresh session (a new handshake) with the operation ready.
	Open func(ctx context.Context) (*Session, error)
	// BytesPerOp is the payload bytes of one operation, both ways for a call, one way for a stream.
	BytesPerOp int64
	// ItemsPerOp is the number of items of one stream operation, 0 for a call.
	ItemsPerOp int
	// Codec, when set, times one batch of encodes and decodes and returns the nanoseconds per operation.
	Codec func() (encodeNS, decodeNS float64)
	// Notes are added to the entry.
	Notes []string
}

// Options are the switches that change how a cell is measured; 0 means the automatic rule.
type Options struct {
	Calls, Runs, Warmup int
	// Histogram writes rtt_histogram_us; Slow lists the calls above 100 ms (case R).
	Histogram, Slow bool
	// Start and End are called once, right before the first measured run and right after the last.
	Start, End func()
}
