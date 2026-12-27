package link

// writer is the goroutine that blocks in the transport. The owner gives it one
// unit at a time and polls the core again only when it answered, so the buffer
// of the unit is the owner's buffer and no copy is made.
func (l *link) writer() {
	defer l.wg.Done()
	for unit := range l.out {
		l.sent <- l.tr.Send(l.ctx, unit)
	}
}
