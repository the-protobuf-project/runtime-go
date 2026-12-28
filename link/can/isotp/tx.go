package isotp

type txState uint8

const (
	txIdle   txState = iota
	txReady          // a frame is ready to go: the first, or a CF once the time is there
	txAtPort         // the frame is with the port: N_As runs
	txWaitFC         // the FF or the last CF of a block is on the bus: N_Bs runs
	txPause          // between two CFs: STmin
)

// Sender is the sender of one direction: one unit on its way at a time (spec.md 4.8,
// Sender). It never repeats a unit: a failed transfer loses it and Link repairs it.
type Sender struct {
	fd      bool
	txdl    int
	ctr     *Counters
	split   *Split
	state   txState
	at      uint64 // when N_As or N_Bs runs from; in txPause, when the next CF may go
	bs      int    // the BS of the last CTS
	stmin   int    // its STmin in milliseconds
	left    int    // the CFs of the block that are not yet sent
	waits   int    // the WAITs in a row for this block
	last    bool   // the frame at the port is the last of the unit
	isFirst bool   // the frame at the port is the first
	cfAt    uint64 // when the last CF was confirmed
	hadCF   bool   // a CF of this unit has been confirmed
}

// NewSender makes the sender of a link of the format fd with TX_DL txdl (8 for
// classic, an FD length from 8 to 64); a bad one is INVALID_ARGUMENT.
func NewSender(fd bool, txdl int, c *Counters) (*Sender, error) {
	if err := CheckTXDL(fd, txdl); err != nil || c == nil {
		return nil, bad("sender for TX_DL %d", txdl)
	}
	return &Sender{fd: fd, txdl: txdl, ctr: c}, nil
}

// Idle reports whether no unit is on its way.
func (s *Sender) Idle() bool { return s.state == txIdle }

// Abort ends the transfer under way: the unit is lost; nothing is counted.
func (s *Sender) Abort() { s.state, s.split = txIdle, nil }

// Start begins a unit of 1 to 65535 bytes; it is read until the transfer ends and
// must not change. It is [ErrBusy] when a unit is on its way and INVALID_ARGUMENT for a bad length.
func (s *Sender) Start(unit []byte) error {
	if s.state != txIdle {
		return ErrBusy
	}
	sp, err := NewSplit(s.fd, s.txdl, unit)
	if err != nil {
		return err
	}
	s.split, s.state = sp, txReady
	s.bs, s.stmin, s.left, s.waits, s.hadCF = 0, 0, 0, 0, false
	return nil
}

// Next gives the next frame to hand to the port when one is due (the first frame;
// a CF after the FC and after STmin). N_As runs from this call to [Sender.Sent].
func (s *Sender) Next(now uint64) ([]byte, bool) {
	if s.state == txPause && now >= s.at {
		s.state = txReady
	}
	if s.state != txReady {
		return nil, false
	}
	first := !s.split.Started()
	f, ok := s.split.Next()
	if !ok {
		return nil, false
	}
	s.isFirst, s.last = first, s.split.Done()
	s.state, s.at = txAtPort, now
	return f, true
}

// Sent tells the sender that the port confirmed the frame given by Next. It is
// true when the unit is all sent (an SF or the last CF: complete for the sender).
func (s *Sender) Sent(now uint64) bool {
	if s.state != txAtPort {
		return false
	}
	if s.last {
		s.Abort()
		return true
	}
	if !s.isFirst {
		s.cfAt, s.hadCF = now, true
	}
	if s.isFirst || (s.bs != 0 && s.left-1 == 0) { // after the FF, or the last CF of a block: the next FC decides
		s.isFirst, s.state, s.at = false, txWaitFC, now
	} else {
		s.left--
		s.state, s.at = txPause, now+uint64(s.stmin)
	}
	return false
}

// FC gives the sender a frame that is an FC: the next CFs may go (CTS), it waits
// (WAIT; the fourth in a row aborts), or it aborts. An FC that arrives when the
// sender waits for none is CAN_UNEXPECTED, a short one CAN_BAD_FRAME.
func (s *Sender) FC(now uint64, d []byte) {
	if s.state != txWaitFC {
		if k, _, _ := ParseFC(d); k == FCBad {
			s.ctr.BadFrame++
		} else {
			s.ctr.Unexpected++
		}
		return
	}
	switch k, bs, st := FCStep(&s.waits, d, s.ctr); k {
	case FCCTS:
		s.bs, s.stmin, s.left, s.state = bs, st, bs, txReady
		if s.hadCF && now < s.cfAt+uint64(st) { // STmin holds from the last CF, also across a block
			s.state, s.at = txPause, s.cfAt+uint64(st)
		}
	case FCWait:
		s.at = now
	case FCAbort:
		s.Abort()
	}
}

// Tick checks N_As and N_Bs: it is true when one has run out (the transfer is
// aborted and counted); the caller then tells the port to abort its queued frames.
func (s *Sender) Tick(now uint64) bool {
	if (s.state != txAtPort && s.state != txWaitFC) || now-s.at < TimeoutMS {
		return false
	}
	if s.state == txAtPort {
		s.ctr.NAs++
	} else {
		s.ctr.NBs++
	}
	s.Abort()
	return true
}

// Due is the time the sender next needs a call (a timer, or STmin), or [NoTime].
func (s *Sender) Due() uint64 {
	switch s.state {
	case txPause:
		return s.at
	case txAtPort, txWaitFC:
		return s.at + TimeoutMS
	}
	return NoTime
}
