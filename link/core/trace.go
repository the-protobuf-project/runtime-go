package core

import "github.com/the-protobuf-project/runtime-go/link/trace"

// tracing is the call tracing of one core (docs/tracing-hooks.md, section 3):
// the hook, its mask and the number of the next event. It is off while the hook
// is nil or the mask is 0, and then every site costs one nil check.
type tracing struct {
	t        trace.Tracer
	mask     trace.Mask
	above    bool   // the layer above brackets the handlers of REQUESTs ([Core.TraceHandler])
	n        uint32 // the number of the last event
	in       bool   // the hook is running: every entry point answers ErrBadState
	frozen   bool   // the events carry the nonces below: a session is ending
	my, peer uint32
	unit     int // bytes of the unit being received, for PKT_DROP; 0 outside one
	control  int // its control byte, or -1
}

func (t *tracing) init(cfg *Config) {
	t.control = -1
	if cfg.Trace != nil && cfg.TraceMask != 0 {
		t.t, t.mask, t.above = cfg.Trace, cfg.TraceMask&trace.AllMask, cfg.TraceHandlersAbove
	}
}

// wants reports whether an event of group g goes to the hook.
func (t *tracing) wants(g trace.Mask) bool { return t.t != nil && t.mask&g != 0 }

// traceEmit numbers the event, gives it the time and the session key and calls the
// hook. The hook runs in the state of a callback, so a transport entry point
// called from it answers ErrBadState, and a panic of it is kept and raised
// again when the entry point is done (the way a listener's is).
func (c *Core) traceEmit(e *trace.Event) {
	t := &c.tr
	t.n++
	e.N, e.NowMs = t.n, c.lastNow
	if t.frozen {
		e.MyNonce, e.PeerNonce = t.my, t.peer
	} else {
		e.MyNonce, e.PeerNonce = c.s.myNonce, c.s.peerNonce
	}
	t.in = true
	c.callHook(*e)
	t.in = false
}

func (c *Core) callHook(e trace.Event) {
	c.rep.depth++
	defer c.rep.settle(nil)
	c.tr.t.Trace(e)
}

// freeze makes the events of a session loss carry the nonces of the session
// that ends; thaw gives the live ones back.
func (c *Core) freeze() {
	c.tr.frozen, c.tr.my, c.tr.peer = true, c.s.myNonce, c.s.peerNonce
}

func (c *Core) thaw() { c.tr.frozen = false }

// session emits SESSION_OPEN or SESSION_LOST.
func (c *Core) traceSession(code trace.Code, aux int) {
	if c.tr.wants(trace.Session) {
		e := trace.Event{Code: code, Aux: uint32(aux)}
		c.traceEmit(&e)
	}
}

// TraceHandler tells the hook that the handler of the served call callID, which
// a layer above the core runs elsewhere (a goroutine of its own), ends (the core
// itself reports the begin, at the hand-over; a layer that begins on its own
// may say so with begin); status is the result as an ACK status (0 OK) of an end, and atNs the
// stamp of the moment, 0 for the layer of the hook to stamp. It is for a core
// built with [Config.TraceHandlersAbove] and, like every call into the core, not
// for a callback: it returns [ErrBadState] inside one.
func (c *Core) TraceHandler(begin bool, channel, id, callID, status int, atNs int64) error {
	if c.rep.inCallback() || c.tr.in {
		return ErrBadState
	}
	if c.tr.wants(trace.Calls) {
		code := trace.HandlerEnd
		if begin {
			code = trace.HandlerBegin
		}
		e := trace.Event{Code: code, Side: 1, Channel: uint8(channel), Kind: 1, ID: uint16(id),
			CallID: uint16(callID), Status: uint8(status), AtNs: atNs}
		c.traceEmit(&e)
	}
	return nil
}
