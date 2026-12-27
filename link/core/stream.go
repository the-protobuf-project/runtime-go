package core

// streamState holds the counters of the end of a stream that a call entry
// plays (spec.md section 7.7); all counters are u8 and wrap.
type streamState struct {
	sent, limit, received, consumed, granted uint8
	ended, endWait, grantWait                bool
	out                                      *txMsg
}

func (s *streamState) reset() { *s = streamState{} }

// start gives the initial credit: the peer's window to send, our own granted.
func (s *streamState) start(peerWindow, ownWindow int) {
	s.reset()
	s.limit, s.granted = uint8(peerWindow), uint8(ownWindow)
}

func (s *streamState) hasCredit() bool { return s.sent != s.limit }

func (s *streamState) unconsumed() int { return int(s.received - s.consumed) }

func (s *streamState) current(window int) uint8 { return s.consumed + uint8(window) }

// consume counts n items as taken and says whether a grant is pending.
func (s *streamState) consume(n, window int) bool {
	s.consumed += uint8(n)
	if int(s.current(window)-s.granted) >= (window+1)/2 {
		s.grantWait = true
	}
	return s.grantWait
}

// buildGrant is the limit that a grant taken now carries.
func (s *streamState) buildGrant(window int) uint8 {
	s.granted, s.grantWait = s.current(window), false
	return s.granted
}

// applyGrant takes a limit from the peer and says whether it raised ours.
func (s *streamState) applyGrant(v uint8) bool {
	d := v - s.sent
	raised := d <= maxStreamWindow && d > s.limit-s.sent
	if d <= maxStreamWindow {
		s.limit = v
	}
	return raised
}
