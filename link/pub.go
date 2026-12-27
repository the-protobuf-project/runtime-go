package link

import (
	"context"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// published is what the owner shows to the other goroutines after each step.
type published struct {
	mu      sync.Mutex
	state   core.State
	info    core.PeerInfo
	ctr     core.Counters
	changed chan struct{} // closed and replaced when the state changes
}

func (p *published) init() { p.changed = make(chan struct{}) }

func (l *link) publish() {
	p := &l.pub
	st, info, ctr := l.c.State(), l.c.Peer(), l.c.Counters()
	p.mu.Lock()
	if st != p.state {
		close(p.changed)
		p.changed = make(chan struct{})
	}
	p.state, p.info, p.ctr = st, info, ctr
	p.mu.Unlock()
}

// State returns the state of the session as the owner left it.
func (l *link) State() State {
	l.pub.mu.Lock()
	defer l.pub.mu.Unlock()
	return l.pub.state
}

// Info returns what the link knew about the peer after its last step.
func (l *link) Info() Info {
	l.pub.mu.Lock()
	defer l.pub.mu.Unlock()
	return l.pub.info
}

// Counters returns the counters after the last step.
func (l *link) Counters() Counters {
	l.pub.mu.Lock()
	defer l.pub.mu.Unlock()
	return l.pub.ctr
}

// WaitOpen waits until the state is OPEN, or ctx ends, or the link closes.
func (l *link) WaitOpen(ctx context.Context) error {
	for {
		l.pub.mu.Lock()
		st, changed := l.pub.state, l.pub.changed
		l.pub.mu.Unlock()
		if err := l.usable(); err != nil {
			return err
		}
		if st == StateOpen {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-l.quit:
			return ErrClosed
		}
	}
}

// Events returns the events; 64 are kept and the oldest are dropped. It is
// closed when the link has closed.
func (l *link) Events() <-chan Event { return l.evs }

func (l *link) bufferSize() int { return l.cfg.SubscribeBuffer }

// emit queues an event without ever waiting: a full queue loses its oldest.
func (l *link) emit(e Event) {
	for {
		select {
		case l.evs <- e:
			return
		default:
		}
		select {
		case <-l.evs:
		default:
		}
	}
}

// emitSetup turns the setup events of the core into events of the link.
func (l *link) emitSetup(e core.Event) {
	switch e.Code {
	case core.EventNamesDiffer:
		l.emit(Event{Kind: EventNamesDiffer})
	case core.EventSchemasDiffer:
		l.emit(Event{Kind: EventSchemasDiffer})
	case core.EventIncompatible:
		l.emit(Event{Kind: EventIncompatible})
	case core.EventNoCodec:
		l.emit(Event{Kind: EventNoCommonCodec})
	case core.EventNotOpen:
		l.emit(Event{Kind: EventSetupRefused, Status: Code(e.Arg)})
	case core.EventSecurityRefused:
		l.emit(Event{Kind: EventSecurityRefused, Status: Code(e.Arg)})
	case core.EventSecurityDiffers:
		l.emit(Event{Kind: EventSecurityDiffers})
	}
}
