package peer

import (
	"strconv"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// counterOrder is the order of the counters line (interop.md section 3).
var counterOrder = [...]core.Counter{
	core.PacketsIn, core.PacketsOut, core.Retransmits, core.SessionsOpened, core.SessionsLost,
	core.WouldBlock, core.CallsExpired, core.HandlerBadResult, core.RefusedBusy, core.DropNoSlot,
}

func countersLine(c *core.Core) string {
	s := "counters"
	if c == nil {
		return s + " 0 0 0 0 0 0 0 0 0 0"
	}
	for _, n := range counterOrder {
		s += " " + strconv.FormatUint(uint64(c.Counter(n)), 10)
	}
	return s
}

// executor runs one parsed command on the link of its holder and writes the answer.
type executor struct {
	h   *holder
	ans *answer
}

// run runs c; false after quit. A command but init and quit before init is a
// [lineError].
func (e *executor) run(c command) (bool, error) {
	switch c.name {
	case "init":
		e.ans.finish(e.h.init(c.init), "")
	case "quit":
		e.ans.finish(0, "")
		return false, nil
	default:
		if e.h.core == nil {
			return true, lineError("no link: send init first")
		}
		e.linked(c)
	}
	return true, nil
}

func (e *executor) linked(c command) {
	k := e.h.core
	switch c.name {
	case "poll":
		buf := make([]byte, k.WireUnitSize())
		n, err := k.PollSend(buf, c.t)
		extra := "none"
		if n > 0 {
			extra = "unit " + encodeHex(buf[:n])
		}
		e.ans.finish(core.Code(err), extra)
	case "deadline":
		extra := "none"
		if d := k.NextDeadline(); d != core.NoDeadline {
			extra = "deadline " + strconv.FormatUint(d, 10)
		}
		e.ans.finish(0, extra)
	case "counters":
		e.ans.finish(0, countersLine(k))
	default:
		e.ans.finish(e.act(k, c), "")
	}
}

// act runs a command that changes the link or sends and returns its rc.
func (e *executor) act(k *core.Core, c command) int {
	switch c.name {
	case "up":
		// "up" takes its nonce from the series also when the core ignores it.
		return core.Code(k.TransportUp(e.h.nonces.next(), c.t))
	case "down":
		return core.Code(k.TransportDown(c.t))
	case "close":
		return core.Code(k.Close(0, c.t))
	case "restart":
		return e.h.restart(c.t)
	case "tick":
		return core.Code(k.Tick(c.t))
	case "set_mtu":
		return core.Code(k.SetMTU(toInt(c.mtu), c.t))
	case "rx":
		return core.Code(k.Receive(c.data, c.t))
	}
	return e.traffic(k, c)
}

func (e *executor) traffic(k *core.Core, c command) int {
	tags := e.h.tags
	switch c.name {
	case "publish":
		ch := toInt(c.channel)
		named := c.acked && tags.beginPublish(ch, c.tag)
		err := k.Publish(ch, toInt(c.id), c.acked, c.data, c.t)
		if named && err != nil {
			tags.undoPublish(ch)
		}
		return core.Code(err)
	case "ping":
		named := tags.beginPing(c.tag)
		err := k.Ping(c.t)
		if named && err != nil {
			tags.undoPing()
		}
		return core.Code(err)
	case "call":
		id, err := k.Call(toInt(c.channel), toInt(c.id), toInt(c.deadlineMs), c.data, c.t)
		if err == nil {
			tags.addCall(id, c.tag)
		}
		return core.Code(err)
	case "reply":
		return core.Code(k.Reply(toInt(c.call), toInt(c.status), c.data, c.t))
	case "ritem":
		return core.Code(k.RItem(toInt(c.call), c.data, c.t))
	}
	return e.withCall(k, c)
}

// withCall runs the commands that name a call by its tag (interop.md section
// 8.2); an unknown tag is NOT_FOUND.
func (e *executor) withCall(k *core.Core, c command) int {
	tag, side := c.tag, core.Caller
	if c.name == "consume" {
		tag = c.call
		if c.callee {
			side = core.Callee
			return core.Code(k.Consume(side, toInt(c.call), toInt(c.n), c.t))
		}
	}
	id, ok := e.h.tags.callOf(tag)
	if !ok {
		return core.ErrNotFound.Code()
	}
	switch c.name {
	case "cancel":
		return core.Code(k.Cancel(id, c.t))
	case "item":
		return core.Code(k.Item(id, c.data, c.t))
	case "end":
		return core.Code(k.End(id, c.t))
	}
	return core.Code(k.Consume(side, id, toInt(c.n), c.t))
}
