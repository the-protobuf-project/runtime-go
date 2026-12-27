package link

import (
	"fmt"
	"strings"
	"time"
)

var opNames = [...]string{"publish", "call", "reply", "item", "end", "ritem"}

// DebugState describes what the owner holds, for the report of a test that found
// a stall: the sends that wait, the open calls of both sides with the items they
// buffer, and the state of the core. It asks the owner, so a reply that does not
// come in three seconds says that the owner is stuck. It is not part of [Link].
func (l *link) DebugState() string {
	got := make(chan string, 1)
	if err := l.post(func() { got <- l.dump() }); err != nil {
		return "link closed: " + err.Error()
	}
	select {
	case s := <-got:
		return s
	case <-time.After(3 * time.Second):
		return "the owner did not answer in 3 s"
	}
}

// dump is DebugState on the owner.
func (l *link) dump() string {
	var b strings.Builder
	fmt.Fprintf(&b, "layer: up=%t writer_busy=%t can_send=%t waiting=%d calls=%d streams=%d served=%d\n",
		l.up, l.busy, l.canSend, len(l.waiting), len(l.calls), len(l.streams), len(l.served))
	for i, o := range l.waiting {
		fmt.Fprintf(&b, "  waiting %d: %s channel=%d id=%d blocked=%t parked=%t gone=%t\n",
			i, opNames[o.kind], o.channel, o.id, o.blocked, o.parked, o.gone)
	}
	for id, s := range l.streams {
		fmt.Fprintf(&b, "  stream (caller) call=%d channel=%d finished=%t sealed=%t items=%d/%d\n",
			id, s.channel, s.finished, s.sealed.Load(), len(s.items), cap(s.items))
	}
	for id, sc := range l.served {
		fmt.Fprintf(&b, "  served (callee) call=%d channel=%d request_ended=%t failure=%v items=%d/%d\n",
			id, sc.channel, sc.ended, sc.failed(), len(sc.items), cap(sc.items))
	}
	b.WriteString(l.c.Dump())
	return b.String()
}
