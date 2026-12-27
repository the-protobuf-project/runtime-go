package link

import (
	"context"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// run is the owner goroutine: the one place that calls the core. It waits for a
// transport event, a unit that the writer finished, a posted function, the next
// deadline of the core, or Close; after each it settles.
func (l *link) run() {
	defer l.wg.Done()
	events := l.tr.Events()
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	l.settle()
	for {
		var due <-chan time.Time
		if d := l.c.NextDeadline(); d != core.NoDeadline {
			timer.Reset(l.until(d))
			due = timer.C
		}
		select {
		case ev, ok := <-events:
			if !ok {
				events = nil
			}
			l.onTransport(ev, ok)
		case err := <-l.sent:
			l.busy = false
			if err != nil {
				l.fault(err)
			}
		case f := <-l.cmds:
			f()
		case <-due:
			_ = l.c.Tick(l.now())
		case <-l.quit:
			l.shutdown()
			return
		}
		l.settle()
	}
}

// until is the time from now to the clock value d.
func (l *link) until(d uint64) time.Duration {
	if now := l.now(); d > now {
		return time.Duration(d-now) * time.Millisecond
	}
	return 0
}

// onTransport passes one event of the transport to the core, in order.
func (l *link) onTransport(ev transport.Event, ok bool) {
	if !ok {
		l.down()
		return
	}
	switch ev.Kind {
	case transport.Up:
		if l.up {
			l.down()
		}
		if l.resize(ev.Size) {
			l.epoch, l.stopEp = context.WithCancel(l.ctx)
			l.up = true
			_ = l.c.TransportUp(l.freshNonce(), l.now())
		}
	case transport.UnitSize:
		l.resize(ev.Size)
	case transport.Received:
		if l.up {
			_ = l.c.Receive(ev.Data, l.now())
		}
	case transport.Down:
		l.down()
	}
}

// freshNonce draws a nonce that is not 0 and differs from the last attempt (spec.md 8.1).
func (l *link) freshNonce() uint32 {
	for {
		if n := l.nonce(); n != 0 && n != l.c.LatestNonce() {
			return n
		}
	}
}

// resize gives the core a new unit size; false after a fault, when the core refuses it.
func (l *link) resize(size int) bool {
	if size == 0 || size == l.unit {
		return true
	}
	if err := l.c.SetMTU(size, l.now()); err != nil {
		l.fault(err)
		return false
	}
	l.unit = size
	return true
}

// down tells the core that the transport is not connected.
func (l *link) down() {
	l.up = false
	if l.stopEp != nil {
		l.stopEp()
	}
	_ = l.c.TransportDown(l.now())
}

// fault ends the session after a failure of the transport: nothing is sent
// until the transport says Up again, which starts a new session.
func (l *link) fault(error) {
	l.emit(Event{Kind: EventTransportFault})
	if l.up {
		l.down()
	}
}

// settle acts on what the callbacks recorded, in the order that keeps a session
// loss ahead of the sends that wait, and hands the next unit to the writer.
func (l *link) settle() {
	for {
		if l.lost {
			l.lost = false
			l.failWaiting(l.statusErr("send", core.StatusUnavailable, nil))
		}
		if l.opened {
			l.opened = false
			l.unpark()
		}
		if l.canSend {
			l.canSend = false
			l.retry()
		}
		l.pump()
		if !l.lost && !l.opened && !l.canSend {
			break
		}
	}
	l.publish()
}

// pump takes the next unit from the core when the writer is idle, so that a
// slow transport holds the units in the core's slots (spec.md 6.7).
func (l *link) pump() {
	if l.busy || !l.up {
		return
	}
	if need := l.c.WireUnitSize(); len(l.buf) < need {
		l.buf = make([]byte, need)
	}
	if n, err := l.c.PollSend(l.buf, l.now()); err == nil && n > 0 {
		l.busy = true
		l.out <- sendUnit{l.buf[:n], l.epoch}
	}
}
