package core

import "github.com/the-protobuf-project/runtime-go/link/trace"

// NoDeadline is what NextDeadline returns when no timer is running.
const NoDeadline = ^uint64(0)

// Facts are the facts of the transport binding (spec.md section 4.2). The CRC
// trailer is on when Integrity or Ordered is false; COBS framing is on when
// Boundaries is false. The sixth fact, connected, is the pair of calls
// TransportUp and TransportDown.
type Facts struct {
	// MTU is the unit size at the start: the whole unit with the CRC trailer on a
	// datagram binding (at least 24), at least 20 otherwise, at most 65535.
	MTU int
	// Boundaries: units arrive whole or not at all.
	Boundaries bool
	// Integrity: a corrupt unit is not delivered.
	Integrity bool
	// Ordered: a unit is never delivered after a later one.
	Ordered bool
	// Reliable: while connected, every unit arrives.
	Reliable bool
}

// Config holds the settings of one link (the fields of tpp_link_config that a
// program needs). A zero value of a field that says "0 = default" selects the
// default of spec.md sections 6.5 and 13. Times are milliseconds.
type Config struct {
	MaxPacket           int      // largest packet this side receives, >= 20, default 244
	Channels            int      // channels 0..Channels-1, 1..16, default 4
	MaxMessage          int      // largest payload, 1..65535, default 1024
	RxSlots, TxSlots    int      // reassembly and transmit slots, 0 = 2, at most 255
	MaxCalls            int      // entries in each call table, 0 = 4, at most 255
	FragWindow          int      // W of spec.md 6.1: fragments the peer may have outstanding, 0 = 8, at most 255
	AckTimeoutMs        int      // 0 = 400, or 2000 when both sides are RELIABLE
	Retries             int      // 0 = 5, or 2 when both sides are RELIABLE
	ReassemblyTimeoutMs int      // 0 = 3000
	SetupTimeoutMs      int      // 0 = 10000
	NamesCount          int      // entries in this side's table, 0..12256
	NamesDigests        []uint32 // d(0)..d(n): n+1 values, or none without a table
	SchemaDigest        uint32   // digest of this side's payload schemas
	Codecs              []uint8  // codec ids, most preferred first, 1..8
	StreamWindow        int      // the stream window of spec.md 3.4, 0 = no streaming, at most 15
	// Security makes this side required (spec.md section 10.2) when it is not
	// nil: the crypto interface, the key lookup and the key_id of its own
	// handshakes. A nil Security is an off side. New copies the struct.
	Security *Security
	// Trace is the hook of the call tracing, nil for none; TraceMask chooses the
	// groups of events it gets, 0 for none. With either off every site of the
	// core costs one nil check. The hook runs inside the entry point that caused
	// the event, with no lock, and must not block or call the core.
	Trace     trace.Tracer
	TraceMask trace.Mask
	// TraceHandlersAbove says that the layer above runs the handlers of REQUESTs
	// elsewhere and reports their end with [Core.TraceHandler]: the core then
	// emits HANDLER_BEGIN when it hands a REQUEST over, but HANDLER_END only for a
	// REQUEST the callback refused.
	TraceHandlersAbove bool
}

// NonceSource gives the nonce of each handshake restart (spec.md section 8.1).
type NonceSource func() uint32
