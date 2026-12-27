package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// onHello runs the HELLO rules of spec.md section 8.2 on a valid HELLO.
func (c *Core) onHello(h *wire.Hello, now uint64) {
	switch {
	case h.MyNonce == c.s.myNonce:
		c.ctr[DropBadHello]++
		if c.s.state == StateHello {
			c.s.myNonce = c.freshNonce()
		}
	case c.s.isOpenSession() && h.MyNonce != c.s.peerNonce:
		if h.EchoNonce == c.s.myNonce {
			c.lose(LostPeerRestart)
			c.helloInHello(h, now)
		} else {
			c.hello.sendLimited(now)
		}
	case c.s.state == StateHello:
		c.helloInHello(h, now)
	default:
		if !h.Echo || h.EchoNonce != c.s.myNonce {
			c.hello.sendLimited(now)
		}
	}
}

// helloInHello is steps 3 and 5 for a HELLO that meets state HELLO.
func (c *Core) helloInHello(h *wire.Hello, now uint64) {
	hi, lo := int(h.Versions>>4), int(h.Versions&15)
	agreed := min(ownVersion, hi)
	if agreed < max(ownVersion, lo) {
		if h.MyNonce != c.s.incompNone {
			c.s.incompNone = h.MyNonce
			c.rep.event(EventIncompatible, 0, 0)
			c.hello.pending = true
		}
		return
	}
	p := &c.s.peer
	c.s.peerNonce, c.s.version = h.MyNonce, agreed
	p.maxPacket, p.maxMessage, p.fragWindow = int(h.MaxPacket), int(h.MaxMessage), int(h.FragWindow)
	p.reliable, p.streamWindow, p.namesCount = h.Capabilities&1 != 0, int(h.Capabilities>>4), int(h.NamesCount)
	if h.EchoNonce == c.s.myNonce {
		c.sec.notePeerHello(h)
		c.establish(now)
	} else {
		c.hello.pending = true
	}
}
