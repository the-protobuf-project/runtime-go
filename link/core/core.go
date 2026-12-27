package core

import (
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// Core is one link: the state machine of spec.md sections 3 to 8 and 14. It is
// built in state CLOSED and holds all its state; nothing grows after New. It is
// not safe for concurrent use.
type Core struct {
	cfg    Config
	lim    limits
	bind   binding
	nonces NonceSource
	s      session
	ctr    Counters
	rep    reporter
	hello  helloSender
	ch     chanLayer
	calls  callLayer

	setupAt uint64 // deadline of the setup timeout
	lastNow uint64 // the latest time seen: time never goes back
	rxNow   uint64 // the time of the unit being processed
	split   *wire.Splitter
	emit    func([]byte, wire.DropReason)
	pkt     []byte // the packet being built
	body    []byte // scratch for a message header and payload
}

// New builds a link from its settings, the facts of its transport, the source
// of the nonces of the restarts and the listener. It returns
// [ErrInvalidArgument] for a setting that the C init refuses.
func New(cfg Config, facts Facts, nonces NonceSource, l Listener) (*Core, error) {
	if nonces == nil || l == nil {
		return nil, fmt.Errorf("%w: a nonce source and a listener are needed", ErrInvalidArgument)
	}
	lim, err := newLimits(&cfg, facts)
	if err != nil {
		return nil, err
	}
	cfg.NamesDigests = append([]uint32(nil), cfg.NamesDigests...)
	cfg.Codecs = append([]uint8(nil), cfg.Codecs...)
	c := &Core{cfg: cfg, lim: lim, bind: newBinding(facts), nonces: nonces, setupAt: never}
	c.rep.l = l
	c.s.txCodec, c.s.rxCodec = -1, -1
	c.hello.init()
	c.initChannels()
	c.initCalls()
	c.emit = c.onFrame
	if c.bind.framed {
		c.split = wire.NewSplitter(lim.maxPacket, c.bind.crc)
	}
	c.growScratch()
	return c, nil
}

func (c *Core) growScratch() {
	if n := c.bind.mtu + crcSize + 32; cap(c.pkt) < n {
		c.pkt, c.body = make([]byte, 0, n), make([]byte, 0, n)
	}
}

// enter starts a transport entry point: it refuses a call from a callback,
// takes the time and runs the timers that are due.
func (c *Core) enter(nowMs uint64) (uint64, error) {
	if c.rep.inCallback() {
		return 0, ErrBadState
	}
	c.lastNow = max(c.lastNow, nowMs)
	c.runDue(c.lastNow)
	return c.lastNow, nil
}

// begin starts an application entry point; outer says whether it runs outside
// every callback, in which case timers ran and a panic of a callback is raised
// again by end.
func (c *Core) begin(nowMs uint64) (now uint64, outer bool) {
	c.lastNow = max(c.lastNow, nowMs)
	outer = !c.rep.inCallback()
	if outer {
		c.runDue(c.lastNow)
	}
	return c.lastNow, outer
}

func (c *Core) end(outer bool) {
	if outer {
		c.rep.rethrow()
	}
}

// TransportUp starts the handshake from CLOSED; in any other state it is
// ignored and returns nil. nonce is not 0 ([ErrInvalidArgument] otherwise) and
// differs from the previous attempt's, which is the caller's duty.
func (c *Core) TransportUp(nonce uint32, nowMs uint64) error {
	if _, err := c.enter(nowMs); err != nil {
		return err
	}
	defer c.rep.rethrow()
	if nonce == 0 {
		return ErrInvalidArgument
	}
	c.up(nonce)
	return nil
}

// TransportDown loses the session (cause TRANSPORT_DOWN); every open call ends
// UNAVAILABLE and the state is CLOSED. From state HELLO nothing is reported.
func (c *Core) TransportDown(nowMs uint64) error {
	if _, err := c.enter(nowMs); err != nil {
		return err
	}
	defer c.rep.rethrow()
	c.down()
	return nil
}

// SetMTU reports a new unit size. A size below the packet size kept for a
// message that uses the old size loses the session inside the call with the
// cause MTU (spec.md section 4.2).
func (c *Core) SetMTU(mtu int, nowMs uint64) error {
	if _, err := c.enter(nowMs); err != nil {
		return err
	}
	defer c.rep.rethrow()
	if !c.bind.accepts(mtu) {
		return ErrInvalidArgument
	}
	c.bind.mtu = mtu
	c.growScratch()
	if c.largestKept() > c.bind.usable() {
		c.lose(LostMTU)
	}
	return nil
}

// Receive hands over bytes that arrived: one unit when the binding has
// boundaries, any chunk of a stream otherwise. The core never keeps data.
func (c *Core) Receive(data []byte, nowMs uint64) error {
	now, err := c.enter(nowMs)
	if err != nil {
		return err
	}
	defer c.rep.rethrow()
	c.receive(data, now)
	return nil
}

// Tick runs the timers that are due.
func (c *Core) Tick(nowMs uint64) error {
	if _, err := c.enter(nowMs); err != nil {
		return err
	}
	c.rep.rethrow()
	return nil
}

// NextDeadline returns when Tick must run next, or [NoDeadline].
func (c *Core) NextDeadline() uint64 { return c.nextDeadline() }

// WireUnitSize returns the size that the buffer of PollSend must have, framing
// included, for the unit size now.
func (c *Core) WireUnitSize() int { return c.bind.wireUnitSize() }

// PollSend writes the next unit to send into out and returns its length, or 0
// when there is none. A unit returned here is taken (spec.md section 1): the
// core never offers it again, so the caller sends it and keeps it if the
// transport refuses it. out must hold WireUnitSize bytes.
func (c *Core) PollSend(out []byte, nowMs uint64) (int, error) {
	now, err := c.enter(nowMs)
	if err != nil {
		return 0, err
	}
	defer c.rep.rethrow()
	if len(out) < c.bind.wireUnitSize() {
		return 0, ErrBufferTooSmall
	}
	return c.poll(out, now), nil
}

// State returns the state of the session. It runs no timer and no callback.
func (c *Core) State() State { return c.s.state }

// Peer returns what the core knows about the peer.
func (c *Core) Peer() PeerInfo {
	s := &c.s
	return PeerInfo{State: s.state, Version: s.version, MaxPacket: s.peer.maxPacket,
		MaxMessage: s.peer.maxMessage, FragWindow: s.peer.fragWindow, AgreedNames: s.agreedNames,
		SchemasEqual: s.schemasEqual, TxCodec: s.txCodec, RxCodec: s.rxCodec,
		StreamWindow:  s.peer.streamWindow,
		StreamingUsed: s.peer.streamWindow > 0 && c.lim.streamWindow > 0}
}

// Counter returns the value of one local counter; it wraps at 2^32.
func (c *Core) Counter(n Counter) uint32 {
	if int(n) >= NumCounters {
		return 0
	}
	return c.ctr[n]
}

// Counters returns a snapshot of every counter.
func (c *Core) Counters() Counters { return c.ctr }

// LatestNonce returns the own nonce of the latest session attempt, 0 before the
// first, whoever picked it. A caller that picks the first nonce of the next
// attempt keeps it distinct from this one (spec.md section 8.1).
func (c *Core) LatestNonce() uint32 { return c.s.myNonce }
