package isotp

// deliver hands a complete unit over when there is room, else drops it and counts CAN_RX_FULL.
func (r *Receiver) deliver(n int, room bool, out *RxOut) {
	if !room {
		r.ctr.RxFull++
		return
	}
	out.Unit = r.buf[:n]
}

// start handles a good FF: a reception starts, or the FF is answered OVFLW (too
// long for max_packet, or no room), counted CAN_RX_FULL, and nothing is stored.
func (r *Receiver) start(d []byte, n, at int, room bool, out *RxOut) {
	if n > r.maxPacket+4 || !room {
		r.ctr.RxFull++
		out.FC, out.HasFC = answer(2, 0, 0), true
		return
	}
	r.length, r.ffLen = n, len(d)
	r.got = min(len(d)-at, n)
	copy(r.buf, d[at:at+r.got])
	r.receiving, r.expect, r.block, r.crRunning = true, 1, r.bs, false
	out.FC, out.HasFC = answer(0, r.bs, r.stmin), true
}

// cf handles a CF: its place in the unit (the sequence number first, then its length).
func (r *Receiver) cf(d []byte, room bool, out *RxOut) {
	if !r.receiving {
		r.ctr.Unexpected++
		return
	}
	if int(d[0]&0x0F) != r.expect {
		r.ctr.Seq++
		r.Abort()
		return
	}
	n, missing := len(d)-1, r.length-r.got
	if len(d) > r.ffLen || (len(d) < r.ffLen && n < missing) {
		r.ctr.BadFrame++ // its bytes are lost for good: ISO-TP sends no CF again
		r.Abort()
		return
	}
	n = min(n, missing)
	copy(r.buf[r.got:], d[1:1+n])
	r.got += n
	r.expect = (r.expect + 1) & 15
	switch {
	case r.got == r.length:
		total := r.length
		r.Abort()
		r.deliver(total, room, out)
	case r.bs != 0:
		if r.block--; r.block == 0 {
			r.block, r.crRunning = r.bs, false // N_Cr runs again when the port confirms the FC
			out.FC, out.HasFC = answer(0, r.bs, r.stmin), true
		}
	}
}

// Frame gives the receiver one frame of the peer's identifier (spec.md 4.8,
// Receiver); room says whether the hand-over has room for a unit now. A frame is
// judged by its form first (CAN_BAD_FRAME, nothing changes), then by the engine it
// is for, then by its place in the unit. An SF or an FF during a reception ends it
// (CAN_UNEXPECTED) and starts a new unit; a CF with a wrong N ends it (CAN_SEQ); an
// FC, or a CF with no reception, is CAN_UNEXPECTED. The unit in the result is
// valid until the next call.
func (r *Receiver) Frame(now uint64, d []byte, room bool) (out RxOut) {
	if len(d) == 0 || d[0]>>4 > 3 {
		r.ctr.BadFrame++
		return out
	}
	switch d[0] >> 4 {
	case 3: // an FC needs 3 bytes (a form fault, whatever the engine does); the receiver waits for none
		if len(d) < 3 {
			r.ctr.BadFrame++
		} else {
			r.ctr.Unexpected++
		}
		return out
	case 2:
		r.cf(d, room, &out)
		if r.receiving && r.crRunning {
			r.crAt = now
		}
		return out
	}
	var n, at int
	if d[0]>>4 == 0 {
		n, at = sfLength(d)
	} else {
		n, at = ffLength(d)
	}
	if n == 0 {
		r.ctr.BadFrame++
		return out
	}
	if r.receiving {
		r.ctr.Unexpected++
		r.Abort()
	}
	switch {
	case d[0]>>4 == 1:
		r.start(d, n, at, room, &out)
	case !room: // the buffer may hold a unit that is not taken yet: touch nothing
		r.ctr.RxFull++
	default:
		copy(r.buf, d[at:at+n])
		r.deliver(n, room, &out)
	}
	return out
}
