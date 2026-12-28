package core

import (
	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// arrived names a message whose answer is being decided.
type arrived struct {
	channel, kind, seq uint8
	ackReq, hasHdr     bool
	hdr                wire.Header
}

func arrivedOf(d *wire.Data, a *accepted) arrived {
	return arrived{channel: d.Channel, kind: a.kind, seq: d.Seq, ackReq: d.AckReq, hasHdr: a.hasHdr, hdr: a.hdr}
}

func arrivedOfSlot(s *rxSlot) arrived {
	return arrived{channel: s.channel, kind: s.kind, seq: s.seq, ackReq: s.ackReq, hasHdr: s.hasHdr, hdr: s.hdr}
}

func bare(d *wire.Data) arrived {
	return arrived{channel: d.Channel, kind: d.Kind, seq: d.Seq, ackReq: d.AckReq}
}

// onData is the entry of DATA in ESTABLISHED and OPEN (spec.md section 5).
func (c *Core) onData(d *wire.Data, now uint64) {
	switch {
	case int(d.Channel) >= c.lim.channels:
		c.drop(DropNoChannel)
		if d.AckReq {
			c.ch.absentCh, c.ch.absentSq = int(d.Channel), d.Seq
		}
	case c.violatesAckReq(d):
		c.drop(DropProtocol)
	case d.AckReq:
		c.receiveAcked(d, now)
	default:
		c.receiveBE(d, now)
	}
}

// violatesAckReq is step 2 of spec.md section 5.4.
func (c *Core) violatesAckReq(d *wire.Data) bool {
	first := !d.Frag || d.Offset == 0
	if d.Channel == 0 {
		if !d.AckReq && d.Frag {
			return true
		}
		return first && ((d.Kind <= opPing && !d.AckReq) || (d.Kind == opClose && d.AckReq) ||
			(d.Kind == opSecure && c.sec.required && !d.AckReq))
	}
	last := wire.KindCancel
	if c.lim.streamWindow > 0 {
		last = wire.KindRGrant
	}
	return first && !d.AckReq && d.Kind >= wire.KindRequest && d.Kind <= last
}

// answer ends an acknowledged message with a status: its seq is consumed.
func (c *Core) answer(a arrived, status int, rx *rxState, release bool) {
	if release && a.hasHdr && a.kind == wire.KindRequest {
		c.callAbandoned(a.hdr, status)
	}
	c.answered(a, status)
	if a.channel == 0 && c.sec.required {
		rx.plainSecure = a.kind == opSecure && !c.rxSealed // the note of spec.md section 3.7
	}
	rx.finish(status)
}

// answered counts a refusal and tells the control channel the fate of a SETUP.
func (c *Core) answered(a arrived, status int) {
	if status != ackOK {
		c.ctr[refusedCounter[status]]++
	}
	if a.channel == 0 && a.kind == opSetup {
		c.setupAnswered(status)
	}
	if a.channel == 0 && a.kind == opSecure && c.sec.required && (status == ackTooLarge || status == ackMalformed) {
		c.secRefuse(status) // answered at admission: a refusal of a SECURE message (spec.md section 8.6)
	}
}

// deliver hands a complete message to its handler and returns the ACK status
// (spec.md section 7.3).
func (c *Core) deliver(a arrived, payload []byte, now uint64) int {
	if c.tr.t != nil {
		c.traceIn(&a, payload)
	}
	switch {
	case a.channel == 0:
		return c.completeControl(a.kind, payload)
	case a.kind == wire.KindPublish:
		if c.tr.t != nil {
			c.traceHandler(trace.HandlerBegin, a.channel, a.kind, &a.hdr, nil)
		}
		err := c.rep.message(Message{Channel: int(a.channel), ID: a.hdr.ID, Acknowledged: a.ackReq, Payload: payload})
		if c.tr.t != nil {
			c.traceHandler(trace.HandlerEnd, a.channel, a.kind, &a.hdr, err)
		}
		return c.handlerStatus(err)
	case a.hasHdr:
		return c.callDeliver(a.channel, a.kind, &a.hdr, payload, now)
	}
	return ackUnsupported
}
