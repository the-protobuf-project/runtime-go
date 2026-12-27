package link

import "context"

// sendUnit is one unit for the writer with the context of the transport epoch
// in which the core made it: an epoch is the time from one Up to the next Down.
type sendUnit struct {
	unit []byte
	ctx  context.Context
}

// writer is the goroutine that blocks in the transport. The owner gives it one
// unit at a time and polls the core again only when it answered, so the buffer
// of the unit is the owner's buffer and no copy is made. A unit that the core
// made in an epoch that has ended is not sent: a transport that reconnects must
// never send a unit of an older session on its new connection. The transport
// gets the context of the epoch, and an error it returns after the epoch ended
// is dropped, because the Down event has already told the link.
func (l *link) writer() {
	defer l.wg.Done()
	for u := range l.out {
		var err error
		if u.ctx.Err() == nil {
			err = l.tr.Send(u.ctx, u.unit)
			if u.ctx.Err() != nil {
				err = nil
			}
		}
		l.sent <- err
	}
}
