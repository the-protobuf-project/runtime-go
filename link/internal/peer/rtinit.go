package peer

import (
	"fmt"
	"net"
	"strconv"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// The error lines of the real-time profile for a command before the init and for a second init. interop.md section 2 spells them so, and the C peer says the same.
const (
	errNotInitialised     = "err not initialised"     //nolint:misspell // the wording of interop.md
	errAlreadyInitialised = "err already initialised" //nolint:misspell // the wording of interop.md
)

// onLine handles one command line; it reports true when init made a link.
func (r *rtPeer) onLine(line string) bool {
	c, err := parseCommand(line)
	if err == nil && lockstepOnly[c.name] {
		err = lineError("'" + c.name + "' is a command of the lockstep profile")
	}
	switch {
	case err != nil:
		r.print("err " + ascii(err.Error()))
	case c.name == "quit":
		r.quit = true
	case c.name == "init":
		return r.init(c.init)
	case !r.inited():
		r.print(errNotInitialised)
	case c.name == "counters":
		r.print(countersLine(r.h.core))
	case c.name == "close":
		r.shut()
	default:
		r.add(c)
	}
	return false
}

// init builds the link, opens the socket and brings the transport up by itself.
// A second init, after a good one, is refused.
func (r *rtPeer) init(p initParams) bool {
	switch {
	case r.inited():
		r.print(errAlreadyInitialised)
		return false
	case r.cfg.can && p.flags != flagBoundaries|flagOrdered:
		r.print("err init failed: FLAGS must be 5 over CAN frames")
		return false
	case !r.cfg.can && p.flags != flagBoundaries:
		r.print("err init failed: FLAGS must be 1 over UDP")
		return false
	}
	series := &nonces{seed: p.seed, role: uint64(p.role)}
	r.h.lst.line = r.print
	c, err := core.New(p.config(), p.facts(), series.next, rtListener{r.h.lst, &r.lost})
	if err != nil {
		r.print("err init refused with " + strconv.Itoa(core.Code(err)))
		return false
	}
	if r.cfg.can {
		return r.initCAN(p, c, series)
	}
	local := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: r.local}
	remote := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: r.remote}
	conn, err := net.DialUDP("udp4", local, remote)
	if err != nil {
		r.print(fmt.Sprint("err cannot open the UDP socket on port ", r.local))
		return false
	}
	r.h.core, r.h.params, r.h.nonces, r.conn = c, &p, series, conn
	_ = c.TransportUp(series.next(), r.now) // the peer brings its transport up by itself
	return true
}
