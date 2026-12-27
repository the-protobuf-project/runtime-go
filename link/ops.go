package link

import (
	"context"
	"errors"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

type opKind uint8

const (
	opPublish opKind = iota
	opCall
	opReply
	opItem
	opEnd
	opRItem
)

// result is how an op ends for the goroutine that waits for it.
type result struct {
	payload []byte
	err     error
	codec   Codec // the codec of the session that carried the payload
}

// op is one send of the program, from the moment it is posted until it ends. The
// owner alone reads and writes the fields below done.
type op struct {
	kind    opKind
	channel int
	id      int // topic or method id; for a reply, an item, an END and an RITEM the call id
	ack     bool
	status  int // of a reply
	payload []byte
	until   time.Time // the deadline of a call
	st      *Stream   // set when the call opens a stream: done then ends at acceptance
	done    chan result
	codec   Codec // set with the payload of a reply

	callID   int
	blocked  bool // refused for now (WOULD_BLOCK)
	noCredit bool // refused for want of credit of its stream, not of the channel
	parked   bool // a reply refused as NOT_OPEN, kept until OPEN
	gone     bool // its caller gave up
	finished bool
}

func newOp(kind opKind, channel, id int, payload []byte) *op {
	return &op{kind: kind, channel: channel, id: id, payload: payload, done: make(chan result, 1)}
}

// streamKey names the call that a send of a stream belongs to at its own side:
// the issued call of an ITEM or an END, the served call of an RITEM or a REPLY.
type streamKey struct {
	callee bool
	id     int
}

// side is the end of the call that the key names.
func (k streamKey) side() core.Side {
	if k.callee {
		return core.Callee
	}
	return core.Caller
}

// stream is the call that the op belongs to, for the kinds that are ordered by it.
func (o *op) stream() (streamKey, bool) {
	switch o.kind {
	case opItem, opEnd:
		return streamKey{false, o.id}, true
	case opRItem, opReply:
		return streamKey{true, o.id}, true
	}
	return streamKey{}, false
}

// lane is the queue that keeps the order of this op: its channel.
func (o *op) lane() int { return o.channel }

// finish ends the op once; the waiting goroutine gets payload and err.
func (o *op) finish(payload []byte, err error) {
	if o.finished {
		return
	}
	o.finished = true
	o.done <- result{payload, err, o.codec}
}

// errExpired is the end of a call whose deadline passed before the core took it.
var errExpired = errors.New("link: deadline passed")

// remainingMs is the time left of the deadline of a call, rounded up and held to the wire's range.
func (o *op) remainingMs() int {
	left := time.Until(o.until)
	if left <= 0 {
		return 0
	}
	return min(ceilMs(left), int(MaxDeadline/time.Millisecond))
}

// exec runs the op in the core.
func (l *link) exec(o *op) error {
	now := l.now()
	switch o.kind {
	case opPublish:
		return l.c.Publish(o.channel, o.id, o.ack, o.payload, now)
	case opCall:
		ms := o.remainingMs()
		if ms == 0 {
			return errExpired
		}
		if o.st != nil && !l.c.Peer().StreamingUsed {
			return core.ErrUnsupported
		}
		id, err := l.c.Call(o.channel, o.id, ms, o.payload, now)
		o.callID = id
		return err
	case opReply:
		return l.c.Reply(o.id, o.status, o.payload, now)
	case opItem:
		return l.c.Item(o.id, o.payload, now)
	case opEnd:
		return l.c.End(o.id, now)
	}
	return l.c.RItem(o.id, o.payload, now)
}

// accepted records an op that the core took: it ends now, or when its completion comes.
func (l *link) accepted(o *op) {
	switch {
	case o.kind == opPublish && o.ack:
		l.acks[o.channel] = o
	case o.kind == opCall:
		l.calls[o.callID] = o
		if o.st != nil {
			o.st.callID = o.callID
			l.streams[o.callID] = o.st
			o.finish(nil, nil)
		}
	case o.kind == opReply:
		l.endServed(o.id, context.Canceled)
		o.finish(nil, nil)
	default:
		o.finish(nil, nil)
	}
}
