package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

const (
	beStaleWindow = 16 // BE_STALE_WINDOW of spec.md section 5.2
)

// rxState is the receiver state of one channel (spec.md section 5.2): both
// sequence spaces and the pending ACKs.
type rxState struct {
	expected, lastStatus uint8
	finished             bool
	lastBe               uint8
	haveBe               bool
	finalPending         bool
	plainSecure          bool // the message finished last was a SECURE message that arrived plain (spec.md section 3.7)
	progressSeq          uint8
	progressOffset       int
}

// finish ends the current acknowledged message with a status.
func (r *rxState) finish(status int) {
	r.lastStatus, r.finished = uint8(status), true
	r.expected++
	r.markFinal()
}

// markFinal marks the final ACK pending; it supersedes a progress ACK.
func (r *rxState) markFinal() { r.finalPending, r.progressOffset = true, 0 }

func (r *rxState) markProgress(seq uint8, offset int) { r.progressSeq, r.progressOffset = seq, offset }

// takeAck builds the pending ACK of channel ch into c.pkt: the final one first.
func (c *Core) takeAck() bool {
	for ch := range c.ch.rx {
		r := &c.ch.rx[ch]
		switch {
		case r.finalPending:
			r.finalPending = false
			c.sec.ackPlain = ch == 0 && r.plainSecure
			c.pkt = wire.AppendAck(c.pkt[:0], wire.Ack{Channel: uint8(ch), Status: r.lastStatus, Seq: r.expected - 1})
			return true
		case r.progressOffset > 0:
			c.sec.ackPlain = ch == 0 && c.secureSlot(r.progressSeq)
			c.pkt = wire.AppendAck(c.pkt[:0], wire.Ack{Progress: true, Channel: uint8(ch), Seq: r.progressSeq,
				Offset: r.progressOffset})
			r.progressOffset = 0
			return true
		}
	}
	if c.ch.absentCh >= 0 {
		c.pkt = wire.AppendAck(c.pkt[:0], wire.Ack{Channel: uint8(c.ch.absentCh), Status: ackUnsupported,
			Seq: c.ch.absentSq})
		c.ch.absentCh = -1
		return true
	}
	return false
}

// markProgress marks a progress ACK for the slot when section 6.2 says one is due.
func (c *Core) markProgress(r *rxState, s *rxSlot, always bool) {
	if !c.bothReliable() && (always || s.count >= (c.lim.fragWindow+1)/2) {
		r.markProgress(s.seq, s.nextOffset)
		s.count = 0
	}
}
