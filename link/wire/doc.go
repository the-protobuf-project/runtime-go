// Package wire is the byte layer of Link: pure functions on byte slices, with no
// state beyond the stream splitter, no clock and no I/O.
//
// It holds the CRC-32 trailer (spec.md section 4.3), COBS framing and the stream
// splitter (4.4), varints, the packets HELLO, DATA and ACK (3.2 to 3.5) and the
// message headers of every kind (7.1). Every parser reports the drop reason of
// spec.md section 3.6 instead of an error, and never panics on any input: the
// decoders are fuzzed. The engine in package core owns the rules that need
// state, such as sequence numbers, slots and sessions.
//
//	p, drop := wire.Parse(unit)
//	if drop != 0 { /* count it, send nothing */ }
package wire
