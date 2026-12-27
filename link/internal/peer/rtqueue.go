package peer

import (
	"strconv"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

const (
	lanesCount = 19
	pingLane   = 17 // the pings have a queue of their own
	otherLane  = 18 // cancel and reply
)

type waitOp uint8

const (
	opPublish waitOp = iota
	opCall
	opPing
	opCancel
	opReply
)

// waiting is a command that the link has not taken yet.
type waiting struct {
	op               waitOp
	channel, id, tag uint32
	acked            bool
	deadlineMs       uint32
	call, status     uint32
	data             []byte
}

func laneOf(w waiting) int {
	switch w.op {
	case opPing:
		return pingLane
	case opPublish, opCall:
		return min(int(w.channel), 16)
	}
	return otherLane
}

// add queues a publish, call, ping, cancel or reply: after close it ends at once.
func (r *rtPeer) add(c command) {
	w := waiting{channel: c.channel, id: c.id, tag: c.tag, acked: c.acked, deadlineMs: c.deadlineMs,
		call: c.call, status: c.status, data: c.data}
	switch c.name {
	case "publish":
		w.op = opPublish
	case "call":
		w.op = opCall
	case "ping":
		w.op = opPing
	case "cancel":
		w.op = opCancel
	default:
		w.op = opReply
	}
	if r.closed {
		r.endClosed(w)
		return
	}
	i := laneOf(w)
	r.lanes[i] = append(r.lanes[i], w)
}

// shut is the close command: the open results end UNAVAILABLE in callbacks and
// every waiting command ends at once.
func (r *rtPeer) shut() {
	_ = r.h.core.Close(0, r.now)
	r.closed = true
	for i := range r.lanes {
		for _, w := range r.lanes[i] {
			r.endClosed(w)
		}
		r.lanes[i] = nil
	}
}

func (r *rtPeer) endClosed(w waiting) {
	tag := strconv.FormatUint(uint64(w.tag), 10)
	switch {
	case w.op == opCall:
		r.print("result " + tag + " 14 -")
	case w.op == opPing || (w.op == opPublish && w.acked):
		r.print("done " + tag + " 14")
	case w.op == opPublish:
		r.print("refused " + tag + " " + strconv.Itoa(core.ErrNotOpen.Code()))
	}
}

func (r *rtPeer) queued(tag uint32) bool {
	for i := 0; i < pingLane; i++ {
		for _, w := range r.lanes[i] {
			if w.tag == tag {
				return true
			}
		}
	}
	return false
}

// take offers one command to the link; false means keep it (WOULD_BLOCK or
// NOT_OPEN: a suspending API waits there).
func (r *rtPeer) take(w waiting) bool {
	k, tags := r.h.core, r.h.tags
	var err error
	switch w.op {
	case opPublish:
		ch := toInt(w.channel)
		named := w.acked && tags.beginPublish(ch, w.tag)
		err = k.Publish(ch, toInt(w.id), w.acked, w.data, r.now)
		if named && err != nil {
			tags.undoPublish(ch)
		}
	case opCall:
		var id int
		id, err = k.Call(toInt(w.channel), toInt(w.id), toInt(w.deadlineMs), w.data, r.now)
		if err == nil {
			tags.addCall(id, w.tag)
		}
	case opPing:
		if tags.ping != nil || !tags.beginPing(w.tag) {
			return false
		}
		if err = k.Ping(r.now); err != nil {
			tags.undoPing()
		}
	case opCancel:
		if r.queued(w.tag) {
			return false // the call it ends was not taken yet
		}
		if id, ok := tags.callOf(w.tag); ok {
			_ = k.Cancel(id, r.now)
		}
		return true
	case opReply:
		err = k.Reply(toInt(w.call), toInt(w.status), w.data, r.now)
	}
	if code := core.Code(err); code == core.ErrWouldBlock.Code() || code == core.ErrNotOpen.Code() {
		return false
	} else if err != nil && w.op != opReply {
		r.print("refused " + strconv.FormatUint(uint64(w.tag), 10) + " " + strconv.Itoa(code))
	} else if err == nil && w.op == opPublish && !w.acked {
		r.print("sent " + strconv.FormatUint(uint64(w.tag), 10))
	}
	return true
}

// offer gives the waiting commands to the link, in order per lane; it reports
// whether the link took one.
func (r *rtPeer) offer() (took bool) {
	if r.lostAt != r.lost { // the call ids of a lost session are void
		r.lanes[otherLane] = filterReplies(r.lanes[otherLane])
		r.lostAt = r.lost
	}
	for i := 0; i < otherLane; i++ {
		for len(r.lanes[i]) > 0 && r.take(r.lanes[i][0]) {
			r.lanes[i], took = r.lanes[i][1:], true
		}
	}
	rest := r.lanes[otherLane][:0]
	for _, w := range r.lanes[otherLane] {
		if r.take(w) {
			took = true
		} else {
			rest = append(rest, w)
		}
	}
	r.lanes[otherLane] = rest
	return took
}

func filterReplies(ws []waiting) []waiting {
	out := ws[:0]
	for _, w := range ws {
		if w.op != opReply {
			out = append(out, w)
		}
	}
	return out
}

// pump runs the timers, sends every unit the core has and offers the waiting
// commands again, until nothing moves.
func (r *rtPeer) pump() {
	k := r.h.core
	_ = k.Tick(r.now)
	buf := make([]byte, k.WireUnitSize())
	for {
		took := r.offer()
		sent := 0
		for {
			n, err := k.PollSend(buf, r.now)
			if err != nil || n == 0 {
				break
			}
			_, _ = r.conn.Write(buf[:n])
			sent++
		}
		if !took && sent == 0 {
			return
		}
	}
}
