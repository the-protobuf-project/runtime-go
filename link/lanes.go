package link

import (
	"errors"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// submit takes a new op: it queues behind the waiting ones and every queued
// send is tried in order.
func (l *link) submit(o *op) {
	l.waiting = append(l.waiting, o)
	l.retry()
}

// retry offers the queued sends lane by lane, in order. A send that is refused
// for now holds the later ones of its lane, whatever they would wait for; the
// sends of other lanes are not held up. One exception: a reply passes a call
// that waits, because that call may wait for a call entry that only a reply of
// the peer frees, and the peer's reply may wait behind a call of the peer in the
// same way: two links would wait for each other (Kotlin runtime, Q235).
func (l *link) retry() {
	if len(l.waiting) == 0 {
		return
	}
	held, heldByCall, noCredit := map[int]bool{}, map[int]bool{}, map[streamKey]bool{}
	kept := l.waiting[:0]
	for _, o := range l.waiting {
		k, keyed := o.stream()
		switch {
		case o.gone:
		case held[o.lane()] || (o.kind != opReply && heldByCall[o.lane()]) || (keyed && noCredit[k]):
			o.blocked = true
			kept = append(kept, o)
		case o.parked:
			held[o.lane()] = true
			kept = append(kept, o)
		case l.attempt(o):
		default:
			switch {
			case o.noCredit:
				noCredit[k] = true
			case o.kind == opCall:
				heldByCall[o.lane()] = true
			default:
				held[o.lane()] = true
			}
			kept = append(kept, o)
		}
	}
	clear(l.waiting[len(kept):])
	l.waiting = kept
}

// attempt runs one queued op; true when it leaves the queue.
func (l *link) attempt(o *op) bool {
	err := l.exec(o)
	switch {
	case err == nil:
		l.accepted(o)
		return true
	case errors.Is(err, core.ErrWouldBlock):
		o.blocked = true
		o.noCredit = l.lacksCredit(o)
		return false
	case o.kind == opReply && errors.Is(err, core.ErrTooLarge) && len(o.payload) > 0:
		o.status, o.payload = int(core.StatusInternal), nil
		return l.attempt(o)
	case o.kind == opReply && errors.Is(err, core.ErrNotOpen):
		o.parked = true
		return false
	case o.kind == opReply && errors.Is(err, core.ErrNotFound):
		o.finish(nil, nil) // the call ended while the reply waited: nothing to send
	case errors.Is(err, errExpired):
		o.finish(nil, &StatusError{Code: CodeDeadlineExceeded, Op: "call"})
	default:
		o.finish(nil, err)
	}
	return true
}

// lacksCredit is true when an ITEM or an RITEM was refused for want of credit.
// Only a grant of the peer frees it, so it holds the later sends of its own call
// and no other: a stream that waits for credit must not hold the streams that
// share its channel (spec.md 7.7: two applications that wait to send before they
// consume block each other, but two streams are not one application).
func (l *link) lacksCredit(o *op) bool {
	k, ok := o.stream()
	return ok && (o.kind == opItem || o.kind == opRItem) && !l.c.HasCredit(k.side(), k.id)
}

// unpark lets the replies that the core refused as NOT_OPEN try again.
func (l *link) unpark() {
	for _, o := range l.waiting {
		o.parked = false
	}
	l.retry()
}

// failWaiting ends every send that waits.
func (l *link) failWaiting(err error) {
	for _, o := range l.waiting {
		o.finish(nil, err)
	}
	clear(l.waiting)
	l.waiting = l.waiting[:0]
}

// abandon is the end of a caller that gave up on o: it leaves the queue, or its
// call is cancelled in the core, once (spec.md 7.4). The ones behind it move up.
func (l *link) abandon(o *op) {
	o.gone = true
	for i, w := range l.waiting {
		if w == o {
			l.waiting = append(l.waiting[:i], l.waiting[i+1:]...)
			l.retry()
			return
		}
	}
	switch {
	case o.kind == opCall && l.calls[o.callID] == o && o.st == nil:
		delete(l.calls, o.callID)
		_ = l.c.Cancel(o.callID, l.now())
	case o.kind == opPublish && o.ack && l.acks[o.channel] == o:
		delete(l.acks, o.channel) // the message may still arrive: at most once is kept
	}
}
