package main

import (
	"context"
	"sync"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/cells"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/drivers"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
)

// measured tallies the sessions of a device after the first: the first is the warm-up of the host, and every later one is a run.
type measured struct {
	mu             sync.Mutex // guards the fields: watch writes them, the loop of runDevice asks idleFor
	sessions, runs int
	open           bool
	start          runner.Snapshot
	handled0       int64
	calls, lost    int64
	sum            runner.Snapshot
	last           time.Time
}

// watch follows the events of the link: it takes the counts at the open of a measured session and adds the difference when it ends.
// The calls count from the end of the session before, not from the open: the event of the open is read here after the link is open, so a
// handler can have served the first call by then, and it would be missing.
func (m *measured) watch(ctx context.Context, e *drivers.End, done chan<- struct{}) {
	defer close(done)
	ev := e.Link.Events()
	for {
		select {
		case <-ctx.Done():
			m.mu.Lock()
			m.close(e)
			m.mu.Unlock()
			return
		case x, ok := <-ev:
			if !ok {
				m.mu.Lock()
				m.close(e)
				m.mu.Unlock()
				return
			}
			m.mu.Lock()
			switch x.Kind {
			case link.EventOpen:
				m.sessions++
				m.last = time.Time{}
				if m.sessions >= 2 {
					m.open, m.start = true, e.Snap()
				}
			case link.EventSessionLost:
				if !m.open { // the end of the warm-up: the first run counts from here
					m.handled0 = cells.Handled.Load()
				}
				if m.open && x.Cause != core.LostCloseReceived {
					m.lost++
				}
				m.close(e)
				m.last = time.Now()
			}
			m.mu.Unlock()
		}
	}
}

// idleFor says whether a session was seen and none has been open for longer than d.
func (m *measured) idleFor(d time.Duration) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions > 0 && !m.last.IsZero() && time.Since(m.last) > d
}

// close ends the measured session in progress, if there is one. The caller holds mu.
// The core counts a session that the host closed as lost (LostCloseReceived), and every session of a device ends so; watch counts the
// sessions lost for another cause from the events, since the counter can be ahead of the event that is being read.
func (m *measured) close(e *drivers.End) {
	if !m.open {
		return
	}
	m.open = false
	m.runs++
	if m.runs == 1 { // the sum is known as far as each session is
		m.sum.TxKnown, m.sum.UnitsKnown = true, true
	}
	now := e.Snap()
	m.sum = drivers.Add(m.sum, runner.Snapshot{Retransmits: now.Retransmits - m.start.Retransmits, WouldBlock: now.WouldBlock - m.start.WouldBlock,
		Refused: now.Refused - m.start.Refused, TxBytes: now.TxBytes - m.start.TxBytes,
		TxUnits: now.TxUnits - m.start.TxUnits, TxKnown: now.TxKnown, UnitsKnown: now.UnitsKnown})
	h := cells.Handled.Load()
	m.calls, m.handled0 = m.calls+h-m.handled0, h
}

// entry is the device's entry: its own counts over the measured sessions.
func (m *measured) entry(tmpl report.Entry) report.Entry {
	e := tmpl
	e.Valid, e.Warm, e.Runs, e.CallsTotal, e.AllocMethod = true, true, m.runs, m.calls, "not taken on the device"
	e.Counters = report.Counters{Retransmits: m.sum.Retransmits, WouldBlock: m.sum.WouldBlock, SessionsLost: m.lost, Refused: m.sum.Refused}
	if m.sum.UnitsKnown {
		e.TxUnits = &m.sum.TxUnits
	}
	if m.sum.TxKnown {
		e.TxBytes = &m.sum.TxBytes
	}
	e.Notes = []string{"the device's counts from the open to the loss of every session after the first (the first is the host's warm-up); handshake packets of those sessions are before the open and not counted"}
	if m.runs == 0 {
		why := "no measured session was seen"
		e.Valid, e.InvalidReason = false, &why
	}
	return e
}
