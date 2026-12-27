package peer

import (
	"fmt"
	"strings"
)

// initParams are the numbers of init (interop.md sections 2 and 8.1).
type initParams struct {
	role                                          int // 0 for A, 1 for B
	unit, flags, channels, maxMessage             uint32
	rxSlots, txSlots, maxCalls, ids, streamWindow uint32
	seed                                          uint64
}

// command is one parsed command. Which fields are set depends on name.
type command struct {
	name       string
	t          uint64
	init       initParams
	mtu        uint32
	channel    uint32
	id         uint32
	acked      bool
	tag        uint32
	call       uint32 // CALL of reply and ritem, REF of consume
	status     uint32
	deadlineMs uint32
	callee     bool
	n          uint32
	data       []byte
}

type spec struct {
	min, max int
	build    func(a *words, c *command)
}

func timed(a *words, c *command) { c.t = a.time() }
func bare(*words, *command)      {}

var specs = map[string]spec{
	"init": {10, 11, buildInit},
	"up":   {1, 1, timed}, "down": {1, 1, timed}, "close": {1, 1, timed},
	"restart": {1, 1, timed}, "tick": {1, 1, timed}, "poll": {1, 1, timed},
	"deadline": {0, 0, bare}, "counters": {0, 0, bare}, "quit": {0, 0, bare},
	"set_mtu": {2, 2, func(a *words, c *command) { c.t, c.mtu = a.time(), a.u32() }},
	"rx":      {2, 2, func(a *words, c *command) { c.t, c.data = a.time(), a.hex() }},
	"publish": {6, 6, func(a *words, c *command) {
		c.t, c.channel, c.id = a.time(), a.u32(), a.u32()
		c.acked, c.tag, c.data = a.choice("be", "ack") == 1, a.u32(), a.hex()
	}},
	"call": {6, 6, func(a *words, c *command) {
		c.t, c.channel, c.id, c.deadlineMs = a.time(), a.u32(), a.u32(), a.u32()
		c.tag, c.data = a.u32(), a.hex()
	}},
	"cancel": {2, 2, func(a *words, c *command) { c.t, c.tag = a.time(), a.u32() }},
	"reply": {4, 4, func(a *words, c *command) {
		c.t, c.call, c.status, c.data = a.time(), a.u32(), a.u32(), a.hex()
	}},
	"ping":  {2, 2, func(a *words, c *command) { c.t, c.tag = a.time(), a.u32() }},
	"item":  {3, 3, func(a *words, c *command) { c.t, c.tag, c.data = a.time(), a.u32(), a.hex() }},
	"end":   {2, 2, func(a *words, c *command) { c.t, c.tag = a.time(), a.u32() }},
	"ritem": {3, 3, func(a *words, c *command) { c.t, c.call, c.data = a.time(), a.u32(), a.hex() }},
	"consume": {4, 4, func(a *words, c *command) {
		c.t, c.callee, c.call, c.n = a.time(), a.choice("caller", "callee") == 1, a.u32(), a.u32()
	}},
}

func buildInit(a *words, c *command) {
	p := &c.init
	p.role = a.choice("A", "B")
	p.unit, p.flags, p.channels, p.maxMessage = a.u32(), a.u32(), a.u32(), a.u32()
	p.rxSlots, p.txSlots, p.maxCalls, p.ids = a.u32(), a.u32(), a.u32(), a.u32()
	p.seed = a.seed()
	if a.more() {
		p.streamWindow = a.u32()
	}
	if a.err == nil && (p.flags&1 == 0 || p.flags > 15) {
		a.fail("bad flags %d: bit 0 is required, bits above 3 are unknown", p.flags)
	}
}

// parseCommand turns one line (without its LF) into a command, or returns a
// [lineError]. One CR directly before the LF is dropped; any other CR stays in
// its word, which then does not parse (interop.md section 1).
func parseCommand(line string) (command, error) {
	text := strings.TrimSuffix(line, "\r")
	if text == "" {
		return command{}, lineError("empty line")
	}
	w := strings.Split(text, " ")
	s, ok := specs[w[0]]
	if !ok {
		return command{}, lineError(fmt.Sprintf("unknown command '%s'", shown(w[0])))
	}
	if n := len(w) - 1; n < s.min || n > s.max {
		return command{}, lineError(fmt.Sprintf("wrong number of words for '%s': %d", w[0], n))
	}
	c := command{name: w[0]}
	a := &words{w: w[1:]}
	s.build(a, &c)
	return c, a.err
}
