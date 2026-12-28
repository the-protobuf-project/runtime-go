package isotp

var fdLens = [...]int{12, 16, 20, 24, 32, 48, 64}

// FdLen is the smallest frame data length of CAN FD that holds n bytes: n up to 8,
// else 12, 16, 20, 24, 32, 48 or 64. It is 0 for n above 64.
func FdLen(n int) int {
	if n <= 8 {
		return n
	}
	for _, l := range fdLens {
		if n <= l {
			return l
		}
	}
	return 0
}

// frameLen is the frame data length of a frame that holds n bytes: as they are for
// classic CAN, the next valid length for CAN FD.
func frameLen(fd bool, n int) int {
	if fd {
		return FdLen(n)
	}
	return n
}

// first makes the PCI of the first frame of a unit of n bytes and says how many
// unit bytes that frame holds (spec.md 4.8, Frames): an SF of 1 to 7 bytes, an SF
// with a length byte in an FD frame above 8, an FF, or the FF with the escape.
func first(fd bool, txdl, n int) (pci []byte, held int) {
	switch {
	case n <= 7:
		return []byte{byte(n)}, n
	case fd && txdl > 8 && n <= txdl-2:
		return []byte{0, byte(n)}, n
	case n <= 4095:
		return []byte{0x10 | byte(n>>8), byte(n)}, txdl - 2
	}
	return []byte{0x10, 0, byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}, txdl - 6
}

// Shape is what a sender puts on the bus for a unit, without the bytes (the function can_shape).
type Shape struct {
	First     []byte // the PCI bytes of the first frame
	FirstF    int    // its frame data length
	FirstHeld int    // the unit bytes in it
	CFs       int    // the number of CFs
	LastSeq   int    // the sequence number of the last CF (0 when there is none)
	LastF     int    // its frame data length (0 when there is none)
}

func checkSplit(fd bool, txdl, n int) error {
	if n < 1 || n > MaxUnit {
		return bad("a unit of %d bytes cannot be split", n)
	}
	return CheckTXDL(fd, txdl)
}

// ShapeOf computes the shape of the split of a unit of n bytes, classic (fd false,
// txdl 8) or CAN FD. A unit of 0 bytes or of more than 65535 is INVALID_ARGUMENT.
func ShapeOf(fd bool, txdl, n int) (Shape, error) {
	if err := checkSplit(fd, txdl, n); err != nil {
		return Shape{}, err
	}
	pci, held := first(fd, txdl, n)
	s := Shape{First: pci, FirstHeld: held}
	if held == n {
		s.FirstF = frameLen(fd, len(pci)+n)
		return s, nil
	}
	s.FirstF = txdl
	rest, per := n-held, txdl-1
	s.CFs = (rest + per - 1) / per
	s.LastSeq = s.CFs % 16
	s.LastF = frameLen(fd, 1+rest-(s.CFs-1)*per)
	return s, nil
}

// Split is the split of one unit into frames, one at a time. The unit is read, never
// copied, and must not change until the last frame has been taken.
type Split struct {
	unit    []byte
	off     int
	fd      bool
	txdl    int
	seq     int
	started bool
}

// NewSplit starts the split of a unit of 1 to 65535 bytes; any other length, and a
// TX_DL that is not valid for the format, is INVALID_ARGUMENT and no frame is made.
func NewSplit(fd bool, txdl int, unit []byte) (*Split, error) {
	if err := checkSplit(fd, txdl, len(unit)); err != nil {
		return nil, err
	}
	return &Split{unit: unit, fd: fd, txdl: txdl, seq: 1}, nil
}

// Started reports whether the first frame has been made.
func (s *Split) Started() bool { return s.started }

// Done reports whether every byte of the unit is in a frame.
func (s *Split) Done() bool { return s.started && s.off >= len(s.unit) }

// Next makes the next frame: an SF or an FF first, then CFs; an FD frame is filled
// with CC to a valid length. It is false when the unit is all in frames.
func (s *Split) Next() ([]byte, bool) {
	var f []byte
	var n int
	if !s.started {
		var held int
		f, held = first(s.fd, s.txdl, len(s.unit))
		n, s.started = held, true
	} else {
		if s.off >= len(s.unit) {
			return nil, false
		}
		f = []byte{0x20 | byte(s.seq)}
		s.seq = (s.seq + 1) & 15
		n = min(s.txdl-1, len(s.unit)-s.off)
	}
	f = append(f, s.unit[s.off:s.off+n]...)
	s.off += n
	for len(f) < frameLen(s.fd, len(f)) {
		f = append(f, 0xCC)
	}
	return f, true
}

// FCMake is the FC CTS of a receiver: 30, BS, STmin. The caller checks the ranges ([CheckFC]).
func FCMake(bs, stmin int) [3]byte { return [3]byte{0x30, byte(bs), byte(stmin)} }

// FCKind is what a sender takes from a flow control frame.
type FCKind uint8

// The kinds of FC, by the flow status.
const (
	// FCBad: a frame too short to be an FC (3 bytes).
	FCBad FCKind = iota
	// FCCTS: continue to send, with BS and STmin.
	FCCTS
	// FCWait: wait for the next FC.
	FCWait
	// FCOverflow: the receiver has no room; the transfer aborts.
	FCOverflow
	// FCAbort: a flow status of 3 to 15; the transfer aborts.
	FCAbort
)

// ParseFC reads an FC as a sender does (spec.md 4.8, Sender): the kind, and for a CTS
// the BS and the STmin in milliseconds (0 to 127 as it is, 241 to 249 are 100 to 900
// microseconds rounded up to 1, any other value is 127). Bytes after the third are
// padding, and the BS and STmin of a WAIT or an OVFLW are not looked at.
func ParseFC(d []byte) (kind FCKind, bs, stminMS int) {
	if len(d) < 3 {
		return FCBad, 0, 0
	}
	switch d[0] & 0x0F {
	case 0:
		st := int(d[2])
		switch {
		case st >= 241 && st <= 249:
			st = 1
		case st > 127:
			st = 127
		}
		return FCCTS, int(d[1]), st
	case 1:
		return FCWait, 0, 0
	case 2:
		return FCOverflow, 0, 0
	}
	return FCAbort, 0, 0
}

// FCStep reads one FC of a series that a sender waits on; waits counts the WAITs in
// a row for this block (zero at its start). A short frame is FCBad and counted
// CAN_BAD_FRAME; a CTS resets waits; the first three WAITs are FCWait; an OVFLW, a
// status of 3 to 15 and the 4th WAIT are FCAbort, counted CAN_FC_ABORT.
func FCStep(waits *int, d []byte, c *Counters) (kind FCKind, bs, stminMS int) {
	kind, bs, stminMS = ParseFC(d)
	switch {
	case kind == FCBad:
		c.BadFrame++
	case kind == FCCTS:
		*waits = 0
	case kind == FCWait && *waits < WFTMax:
		*waits++
	default:
		c.FCAbort++
		return FCAbort, 0, 0
	}
	return kind, bs, stminMS
}
