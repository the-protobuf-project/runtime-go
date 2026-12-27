package core

// replayWindow is the replay window of spec.md section 3.7 (RFC 4303 section
// 3.4.3, RFC 6479): the highest counter accepted, hi, and a 64-bit map in which
// bit k says that counter hi - 1 - k was accepted.
type replayWindow struct {
	seen bool
	hi   uint32
	bits uint64
}

// fresh says whether counter n may be accepted: nothing was accepted yet, or n
// is above hi, or it is in the 64 below hi and its bit is clear. It changes
// nothing: the window is marked only after the tag verified.
func (w *replayWindow) fresh(n uint32) bool {
	switch {
	case !w.seen, n > w.hi:
		return true
	case n == w.hi || w.hi-n > 64:
		return false
	}
	return w.bits&(1<<(w.hi-1-n)) == 0
}

// mark records counter n as accepted; the caller has checked [replayWindow.fresh].
func (w *replayWindow) mark(n uint32) {
	switch {
	case !w.seen:
		w.seen, w.hi, w.bits = true, n, 0
	case n > w.hi:
		if shift := n - w.hi; shift <= 64 {
			w.bits = w.bits<<shift | 1<<(shift-1)
		} else {
			w.bits = 0
		}
		w.hi = n
	default:
		w.bits |= 1 << (w.hi - 1 - n)
	}
}

func (w *replayWindow) clear() { *w = replayWindow{} }
