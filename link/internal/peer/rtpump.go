package peer

// offer gives the waiting commands to the link, in order per lane; it reports
// whether the link took one.
func (r *rtPeer) offer() (took bool) {
	if r.lostAt != r.lost { // the call ids of a lost session are void
		r.lanes[otherLane] = filterReplies(r.lanes[otherLane])
		r.lostAt = r.lost
	}
	for i := 0; i < otherLane; i++ {
		for len(r.lanes[i]) > 0 && r.take(r.lanes[i][0]) {
			r.lanes[i], took = r.lanes[i][1:], true
		}
	}
	rest := r.lanes[otherLane][:0]
	for _, w := range r.lanes[otherLane] {
		if r.take(w) {
			took = true
		} else {
			rest = append(rest, w)
		}
	}
	r.lanes[otherLane] = rest
	return took
}

func filterReplies(ws []waiting) []waiting {
	out := ws[:0]
	for _, w := range ws {
		if w.op != opReply {
			out = append(out, w)
		}
	}
	return out
}

// pump runs the timers, sends every unit the core has and offers the waiting
// commands again, until nothing moves.
func (r *rtPeer) pump() {
	if r.can != nil {
		r.pumpCAN()
		return
	}
	k := r.h.core
	_ = k.Tick(r.now)
	buf := make([]byte, k.WireUnitSize())
	for {
		took := r.offer()
		sent := 0
		for {
			n, err := k.PollSend(buf, r.now)
			if err != nil || n == 0 {
				break
			}
			_, _ = r.conn.Write(buf[:n])
			sent++
		}
		if !took && sent == 0 {
			return
		}
	}
}
