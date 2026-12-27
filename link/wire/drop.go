package wire

// DropReason says why a packet was dropped before the sequence rules ran
// (spec.md section 3.6). The zero value means the packet was accepted. The 20
// reasons are in the order of the specification; core.Counter(reason - 1) is
// the counter of the reason.
type DropReason uint8

// The drop reasons of the byte layer and of the stream splitter.
const (
	DropBadFormat      DropReason = iota + 1 // BAD_FORMAT
	DropBadType                              // BAD_TYPE
	DropReservedFlag                         // RESERVED_FLAG
	DropTruncated                            // TRUNCATED
	DropBadVarint                            // BAD_VARINT
	DropBadFragment                          // BAD_FRAGMENT
	DropBadHello                             // BAD_HELLO
	DropCRC                                  // CRC
	DropCOBS                                 // COBS
	DropFrameTooLong                         // FRAME_TOO_LONG
	DropEmptyFrame                           // EMPTY_FRAME
	DropOversize                             // OVERSIZE
	DropNotEstablished                       // NOT_ESTABLISHED
	DropStaleSeq                             // STALE_SEQ
	DropGap                                  // GAP
	DropNoSlot                               // NO_SLOT
	DropNoChannel                            // NO_CHANNEL
	DropUnsolicitedAck                       // UNSOLICITED_ACK
	DropBadAck                               // BAD_ACK
	DropProtocol                             // PROTOCOL
)

// NumDropReasons is the number of drop reasons of a build without security.
const NumDropReasons = 20
