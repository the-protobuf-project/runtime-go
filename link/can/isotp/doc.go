// Package isotp is the ISO-TP engine of the CAN binding of Link (spec.md section
// 4.8): Link's own, with no goroutine, no clock of its own and no port. Frames go in
// and out as bytes and every call that depends on time is given the time in
// milliseconds, as the core of Link is.
//
// The functions that need no state (the frame data lengths, the split of a unit,
// the flow control frame, the identifiers and the range checks of the settings) are
// the function cases of can.linkvec (docs/vectors.md). The sender [Sender] and the
// receiver [Receiver] are state machines that the driver of package can runs: one
// of each for a link, one unit on its way in each direction at a time.
//
// Where 4.8 does not say, the choice is written at the function: a frame too short
// for its PCI in the middle of a reception is counted and the reception goes on,
// and the fourth WAIT in a row aborts. The frame layouts and the forms of the SF by
// frame data length are those of 4.8, which marks them as from memory of ISO
// 15765-2, a standard that was not read.
package isotp

// Limits and timers of spec.md section 4.8.
const (
	// MaxFrame is the largest frame data length (CAN FD).
	MaxFrame = 64
	// MaxUnit is the largest unit, the escape of the first frame included.
	MaxUnit = 65535
	// MinUnit is the smallest unit size a link may be set to: a packet of 20 bytes and the CRC trailer.
	MinUnit = 24
	// TimeoutMS is N_As, N_Ar, N_Bs and N_Cr in milliseconds: fixed, not a setting.
	TimeoutMS = 1000
	// WFTMax is the number of WAITs in a row a sender takes; the next one aborts.
	WFTMax = 3
)

// Counters are the counters of the binding (spec.md 4.8). Each goes up by one for
// each event of its name; the engine updates them and the owner reads them.
type Counters struct {
	BadFrame   uint64 // CAN_BAD_FRAME: a frame that fails its form, or a CF of the wrong length
	Unexpected uint64 // CAN_UNEXPECTED: a frame that no reception or transfer waits for, or an SF or FF during a reception
	Seq        uint64 // CAN_SEQ: a CF with another sequence number than expected
	RxFull     uint64 // CAN_RX_FULL: a unit the receiver has no room for
	NAs        uint64 // CAN_N_AS: the sender's frame was not confirmed in time
	NAr        uint64 // CAN_N_AR: the receiver's FC was not confirmed in time
	NBs        uint64 // CAN_N_BS: no FC came in time
	NCr        uint64 // CAN_N_CR: no CF came in time
	FCAbort    uint64 // CAN_FC_ABORT: the sender aborted on an FC (OVFLW, a status of 3 to 15, the 4th WAIT)
	RxOverrun  uint64 // CAN_RX_OVERRUN: frames the port lost before the application saw them
	Passive    uint64 // CAN_PASSIVE: the port went error passive
	BusOff     uint64 // CAN_BUS_OFF: the port went bus-off
}
