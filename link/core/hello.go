package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

const (
	helloFirstMs = 500
	helloMaxMs   = 4000
	helloRateMs  = 100
)

// helloSender holds the HELLO that waits to be taken and its repeat schedule
// (section 8.2). At most one HELLO is pending.
type helloSender struct {
	pending, scheduled, strayCaused bool
	deadline                        uint64
	interval                        uint64
	lastTaken, lastStrayTaken       uint64
}

func (h *helloSender) init() { h.deadline, h.lastTaken, h.lastStrayTaken = never, never, never }

func (h *helloSender) enter() {
	h.pending, h.scheduled, h.strayCaused = true, true, false
	h.interval, h.deadline, h.lastStrayTaken = helloFirstMs, never, never
}

func (h *helloSender) stopRepeat() {
	h.scheduled, h.strayCaused, h.deadline = false, false, never
}

func (h *helloSender) clear() { h.stopRepeat(); h.pending = false }

// sendLimited asks for a HELLO unless one was taken in the last 100 ms.
func (h *helloSender) sendLimited(now uint64) {
	if elapsed(h.lastTaken, now, helloRateMs) {
		h.pending = true
	}
}

// sendStray asks for a HELLO because of a stray packet, at most one per 100 ms.
func (h *helloSender) sendStray(now uint64) {
	if elapsed(h.lastStrayTaken, now, helloRateMs) {
		h.pending, h.strayCaused = true, true
	}
}

// fire is the repeat timer: the next scheduled HELLO is due.
func (h *helloSender) fire() { h.pending, h.scheduled, h.deadline = true, true, never }

// take builds the pending HELLO into c.pkt and says whether there was one.
func (c *Core) takeHello(now uint64) bool {
	h := &c.hello
	if !h.pending {
		return false
	}
	caps := uint8(c.lim.streamWindow << 4)
	if c.bind.reliable {
		caps |= 1
	}
	c.pkt = wire.AppendHello(c.pkt[:0], wire.Hello{
		Echo: c.s.isOpenSession(), Versions: ownVersion<<4 | ownVersion,
		MyNonce: c.s.myNonce, EchoNonce: c.s.peerNonce,
		MaxPacket: uint16(c.lim.maxPacket), MaxMessage: uint16(c.lim.maxMessage),
		FragWindow: uint8(c.lim.fragWindow), Capabilities: caps, NamesCount: uint16(c.cfg.NamesCount),
	})
	h.pending, h.lastTaken = false, now
	if h.strayCaused {
		h.lastStrayTaken = now
	}
	if h.scheduled {
		h.deadline = plus(now, h.interval)
		h.interval = min(h.interval*2, helloMaxMs)
	}
	h.strayCaused, h.scheduled = false, false
	return true
}
