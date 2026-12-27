package core

// Counter names one local counter of spec.md section 3.6. There are 39: the 20
// drop reasons, the 7 refused statuses, HANDLER_BAD_RESULT, 7 others and the 4
// drop reasons of security, which come last. The first 20 are the drop reasons
// of every build, in the order of wire.DropReason minus one, so the receive
// path can count a drop with Counter(reason - 1). Counters are local,
// start at 0 and are never reset by a session loss.
type Counter uint8

// The counters, in the order of the interop counters line and of this file.
const (
	DropBadFormat      Counter = iota // BAD_FORMAT
	DropBadType                       // BAD_TYPE
	DropReservedFlag                  // RESERVED_FLAG
	DropTruncated                     // TRUNCATED
	DropBadVarint                     // BAD_VARINT
	DropBadFragment                   // BAD_FRAGMENT
	DropBadHello                      // BAD_HELLO
	DropCRC                           // CRC
	DropCOBS                          // COBS
	DropFrameTooLong                  // FRAME_TOO_LONG
	DropEmptyFrame                    // EMPTY_FRAME
	DropOversize                      // OVERSIZE
	DropNotEstablished                // NOT_ESTABLISHED
	DropStaleSeq                      // STALE_SEQ
	DropGap                           // GAP
	DropNoSlot                        // NO_SLOT
	DropNoChannel                     // NO_CHANNEL
	DropUnsolicitedAck                // UNSOLICITED_ACK
	DropBadAck                        // BAD_ACK
	DropProtocol                      // PROTOCOL
	RefusedNotOpen                    // NOT_OPEN
	RefusedUnknownID                  // UNKNOWN_ID
	RefusedUnsupported                // UNSUPPORTED
	RefusedNoHandler                  // NO_HANDLER
	RefusedMalformed                  // MALFORMED
	RefusedTooLarge                   // TOO_LARGE
	RefusedBusy                       // BUSY
	HandlerBadResult                  // HANDLER_BAD_RESULT
	PacketsIn                         // PACKETS_IN
	PacketsOut                        // PACKETS_OUT
	Retransmits                       // RETRANSMITS
	SessionsOpened                    // SESSIONS_OPENED
	SessionsLost                      // SESSIONS_LOST
	WouldBlock                        // WOULD_BLOCK
	CallsExpired                      // CALLS_EXPIRED
	DropPlain                         // PLAIN: a plain packet that a required side does not process
	DropNoKeys                        // NO_KEYS: a SEALED packet at a required side that is not keyed
	DropReplay                        // REPLAY: a SEALED packet whose counter was seen or is below the window
	DropAuth                          // AUTH: a SEALED packet whose tag failed, or a SECURE message answered AUTH
)

// NumCounters is the number of counters: the 35 of every build and the 4 of
// security (spec.md section 3.6). A side that is not required counts none of
// the 4.
const NumCounters = 39

// Counters is a snapshot of every counter, indexed by [Counter].
type Counters [NumCounters]uint32

// Get returns the value of one counter.
func (c Counters) Get(n Counter) uint32 { return c[n] }

var counterNames = [NumCounters]string{
	"BAD_FORMAT",
	"BAD_TYPE",
	"RESERVED_FLAG",
	"TRUNCATED",
	"BAD_VARINT",
	"BAD_FRAGMENT",
	"BAD_HELLO",
	"CRC",
	"COBS",
	"FRAME_TOO_LONG",
	"EMPTY_FRAME",
	"OVERSIZE",
	"NOT_ESTABLISHED",
	"STALE_SEQ",
	"GAP",
	"NO_SLOT",
	"NO_CHANNEL",
	"UNSOLICITED_ACK",
	"BAD_ACK",
	"PROTOCOL",
	"NOT_OPEN",
	"UNKNOWN_ID",
	"UNSUPPORTED",
	"NO_HANDLER",
	"MALFORMED",
	"TOO_LARGE",
	"BUSY",
	"HANDLER_BAD_RESULT",
	"PACKETS_IN",
	"PACKETS_OUT",
	"RETRANSMITS",
	"SESSIONS_OPENED",
	"SESSIONS_LOST",
	"WOULD_BLOCK",
	"CALLS_EXPIRED",
	"PLAIN",
	"NO_KEYS",
	"REPLAY",
	"AUTH",
}

// String returns the name of the counter as the vector files write it.
func (n Counter) String() string {
	if int(n) < len(counterNames) {
		return counterNames[n]
	}
	return "?"
}
