package core

// Core is one link: the state machine of spec.md sections 3 to 8 and 14. It is
// built in state CLOSED and holds all its state; nothing grows after New. It is
// not safe for concurrent use.
type Core struct {
	// fields: work package B (engine)
}

// New builds a link from its settings, the facts of its transport, the source
// of the nonces of the restarts and the listener. It returns
// [ErrInvalidArgument] for a setting that the C init refuses.
func New(cfg Config, facts Facts, nonces NonceSource, l Listener) (*Core, error) {
	return nil, ErrNotImplemented
}

// TransportUp starts the handshake from CLOSED; in any other state it is
// ignored and returns nil. nonce is not 0 ([ErrInvalidArgument] otherwise) and
// differs from the previous attempt's, which is the caller's duty.
func (c *Core) TransportUp(nonce uint32, nowMs uint64) error { return ErrNotImplemented }

// TransportDown loses the session (cause TRANSPORT_DOWN); every open call ends
// UNAVAILABLE and the state is CLOSED. From state HELLO nothing is reported.
func (c *Core) TransportDown(nowMs uint64) error { return ErrNotImplemented }

// SetMTU reports a new unit size. A size below the packet size kept for a
// message that uses the old size loses the session inside the call with the
// cause MTU (spec.md section 4.2).
func (c *Core) SetMTU(mtu int, nowMs uint64) error { return ErrNotImplemented }

// Receive hands over bytes that arrived: one unit when the binding has
// boundaries, any chunk of a stream otherwise. The core never keeps data.
func (c *Core) Receive(data []byte, nowMs uint64) error { return ErrNotImplemented }

// Tick runs the timers that are due.
func (c *Core) Tick(nowMs uint64) error { return ErrNotImplemented }

// NextDeadline returns when Tick must run next, or [NoDeadline].
func (c *Core) NextDeadline() uint64 { return NoDeadline }

// WireUnitSize returns the size that the buffer of PollSend must have, framing
// included, for the unit size now.
func (c *Core) WireUnitSize() int { return 0 }

// PollSend writes the next unit to send into out and returns its length, or 0
// when there is none. A unit returned here is taken (spec.md section 1): the
// core never offers it again, so the caller sends it and keeps it if the
// transport refuses it. out must hold WireUnitSize bytes.
func (c *Core) PollSend(out []byte, nowMs uint64) (int, error) { return 0, ErrNotImplemented }

// State returns the state of the session. It runs no timer and no callback.
func (c *Core) State() State { return StateClosed }

// Peer returns what the core knows about the peer.
func (c *Core) Peer() PeerInfo { return PeerInfo{TxCodec: -1, RxCodec: -1} }

// Counter returns the value of one local counter; it wraps at 2^32.
func (c *Core) Counter(n Counter) uint32 { return 0 }

// Counters returns a snapshot of every counter.
func (c *Core) Counters() Counters { return Counters{} }

// LatestNonce returns the own nonce of the latest session attempt, 0 before the
// first, whoever picked it. A caller that picks the first nonce of the next
// attempt keeps it distinct from this one (spec.md section 8.1).
func (c *Core) LatestNonce() uint32 { return 0 }
