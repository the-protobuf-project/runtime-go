package isotp

// RxOut is what the receiver gives back for one frame: an FC to send and a unit to hand over.
type RxOut struct {
	FC    [3]byte // the FC to send, valid when HasFC
	HasFC bool    // true: send FC
	Unit  []byte  // a unit that is complete, valid until the next call; nil for none
}

// Receiver is the receiver of one direction: one reception at a time (spec.md 4.8,
// Receiver). It has one buffer of max_packet + 4 bytes.
type Receiver struct {
	buf       []byte
	maxPacket int
	bs, stmin int
	ctr       *Counters
	receiving bool
	length    int    // the length of the unit under way
	got       int    // the bytes of it received
	ffLen     int    // the frame data length of its first frame: no CF is longer, a shorter one is the last
	expect    int    // the next sequence number
	block     int    // the CFs left in the block
	crAt      uint64 // when N_Cr runs from
	crRunning bool
}

// NewReceiver makes a receiver for the own max_packet (4 to 65531) that announces
// BS and STmin (whole milliseconds, 0 to 127) in every FC and counts into c.
func NewReceiver(maxPacket, bs, stmin int, c *Counters) (*Receiver, error) {
	if maxPacket < 0 || maxPacket > MaxUnit-4 || c == nil {
		return nil, bad("max_packet %d", maxPacket)
	}
	if err := CheckFC(bs, stmin); err != nil {
		return nil, err
	}
	return &Receiver{buf: make([]byte, maxPacket+4), maxPacket: maxPacket, bs: bs, stmin: stmin, ctr: c}, nil
}

// Busy reports whether a reception is under way.
func (r *Receiver) Busy() bool { return r.receiving }

// Abort drops the reception under way and every byte of it (a transport down, or
// N_Ar); nothing is counted.
func (r *Receiver) Abort() {
	r.receiving, r.length, r.got, r.crRunning = false, 0, 0, false
}

// FCSent tells the receiver that the port confirmed the FC CTS it asked to send:
// N_Cr runs from now.
func (r *Receiver) FCSent(now uint64) {
	if r.receiving {
		r.crAt, r.crRunning = now, true
	}
}

// Tick checks N_Cr: it is true when it has run out (the reception is dropped, CAN_N_CR counted).
func (r *Receiver) Tick(now uint64) bool {
	if !r.receiving || !r.crRunning || now-r.crAt < TimeoutMS {
		return false
	}
	r.ctr.NCr++
	r.Abort()
	return true
}

// Due is the time the receiver next needs a call, or [NoTime].
func (r *Receiver) Due() uint64 {
	if r.receiving && r.crRunning {
		return r.crAt + TimeoutMS
	}
	return NoTime
}

// NoTime is what a Due returns when no timer runs.
const NoTime = ^uint64(0)

func answer(status byte, bs, stmin int) (fc [3]byte) {
	return [3]byte{0x30 | status, byte(bs), byte(stmin)}
}

// sfLength reads an SF: the length of the unit and where its data begins; 0 when the
// frame is bad. The form follows the frame data length (0L with L 1 to 7 up to 8
// bytes; 00 and L with L 1 to F - 2 above 8).
func sfLength(d []byte) (n, at int) {
	if len(d) <= 8 {
		l := int(d[0] & 0x0F)
		if l > 7 || 1+l > len(d) {
			return 0, 1
		}
		return l, 1
	}
	if d[0] != 0 || int(d[1]) > len(d)-2 {
		return 0, 2
	}
	return int(d[1]), 2
}

// ffLength reads an FF: the length of the unit and where its data begins; 0 when the
// frame is bad (under 8 bytes, a length that an SF of the frame would hold, an escape of 4095 or less).
func ffLength(d []byte) (n, at int) {
	if len(d) < 8 {
		return 0, 0
	}
	n, at = int(d[0]&0x0F)<<8|int(d[1]), 2
	if n == 0 {
		n = int(d[2])<<24 | int(d[3])<<16 | int(d[4])<<8 | int(d[5])
		if n <= 4095 {
			return 0, 0
		}
		at = 6
	}
	sfMax := 7
	if len(d) > 8 {
		sfMax = len(d) - 2
	}
	if n <= sfMax {
		return 0, 0
	}
	return n, at
}
