package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/cells"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/drivers"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
)

// deviceOpener returns how the device opens its transport. A serial device makes the pty and says its path first.
func deviceOpener(o *options, out io.Writer) (drivers.Opener, func(), error) {
	none := func() {}
	switch o.transport {
	case "udp":
		return drivers.UDP(o.bind, o.addr, o.unit), none, nil
	case "can":
		return drivers.CAN(o.bind, o.addr, o.unit, false), none, nil
	case "mqtt":
		return drivers.MQTTDevice(o.broker, o.device, o.prefix, o.unit), none, nil
	case "serial":
		p, err := drivers.OpenPty()
		if err != nil {
			return nil, none, err
		}
		fmt.Fprintln(out, "PTY "+p.Path)
		return drivers.SerialDevice(p.Master, o.unit), p.Close, nil
	}
	return nil, none, fmt.Errorf("%w: --role device needs udp, serial, mqtt or can", errUsage)
}

// measured tallies the sessions of a device after the first: the first is the warm-up of the host, and every later one is a run.
type measured struct {
	sessions, runs int
	open           bool
	start          runner.Snapshot
	handled0       int64
	calls          int64
	sum            runner.Snapshot
	last           time.Time
}

// watch follows the events of the link: it takes the counts at the open of a measured session and adds the difference when it ends.
func (m *measured) watch(ctx context.Context, e *drivers.End, done chan<- struct{}) {
	defer close(done)
	ev := e.Link.Events()
	for {
		select {
		case <-ctx.Done():
			m.close(e, false)
			return
		case x, ok := <-ev:
			if !ok {
				m.close(e, false)
				return
			}
			switch x.Kind {
			case link.EventOpen:
				m.sessions++
				m.last = time.Time{}
				if m.sessions >= 2 {
					m.open, m.start, m.handled0 = true, e.Snap(), cells.Handled.Load()
				}
			case link.EventSessionLost:
				m.close(e, x.Cause == core.LostCloseReceived)
				m.last = time.Now()
			}
		}
	}
}

// close ends the measured session in progress, if there is one.
// A session that the host closed is counted as lost by the core (LostCloseReceived); that is how every session of a device ends, so it
// is taken off the count of sessions lost, which then shows only the sessions lost for another cause.
func (m *measured) close(e *drivers.End, ended bool) {
	if !m.open {
		return
	}
	m.open = false
	m.runs++
	if m.runs == 1 { // the sum is known as far as each session is
		m.sum.TxKnown, m.sum.UnitsKnown = true, true
	}
	now := e.Snap()
	if ended {
		now.SessionsLost--
	}
	m.sum = drivers.Add(m.sum, runner.Snapshot{Retransmits: now.Retransmits - m.start.Retransmits, WouldBlock: now.WouldBlock - m.start.WouldBlock,
		SessionsLost: now.SessionsLost - m.start.SessionsLost, Refused: now.Refused - m.start.Refused, TxBytes: now.TxBytes - m.start.TxBytes,
		TxUnits: now.TxUnits - m.start.TxUnits, TxKnown: now.TxKnown, UnitsKnown: now.UnitsKnown})
	m.calls += cells.Handled.Load() - m.handled0
}

// entry is the device's entry: its own counts over the measured sessions.
func (m *measured) entry(tmpl report.Entry) report.Entry {
	e := tmpl
	e.Valid, e.Warm, e.Runs, e.CallsTotal, e.AllocMethod = true, true, m.runs, m.calls, "not taken on the device"
	e.Counters = report.Counters{Retransmits: m.sum.Retransmits, WouldBlock: m.sum.WouldBlock, SessionsLost: m.sum.SessionsLost, Refused: m.sum.Refused}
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

// runDevice serves one cell until it is told to stop (SIGINT, SIGTERM) or no session has been open for --idle, and writes its file.
func runDevice(ctx context.Context, o *options, out, errw io.Writer, releaseOK bool) int {
	cs, err := expand(o)
	if err == nil && (len(cs) != 1 || len(o.layers) != 1 || (o.layers[0] != "gen" && o.layers[0] != "raw")) {
		err = fmt.Errorf("%w: a device serves one case at one layer (gen or raw)", errUsage)
	}
	if err != nil {
		fmt.Fprintln(errw, err)
		return exitUsage
	}
	c, layer := cs[0], o.layers[0]
	open, cleanup, err := deviceOpener(o, out)
	defer cleanup()
	if err != nil {
		fmt.Fprintln(errw, err)
		return exitNoOpen
	}
	raw := layer == "raw"
	doc := newDoc(o, time.Now(), releaseOK)
	doc.Config = record(deviceConfig(o.unit, raw, o.variant), o.transport)
	e, err := open(ctx, deviceConfig(o.unit, raw, o.variant))
	if err != nil {
		fmt.Fprintln(errw, "cannot open the transport:", err)
		return exitNoOpen
	}
	defer e.Close()
	serve := cells.ServeGen
	if raw {
		serve = cells.ServeRaw
	}
	stop, err := serve(e.Link)
	if err != nil {
		fmt.Fprintln(errw, err)
		return exitNoOpen
	}
	defer stop()
	if c.Reading {
		defer cells.Publisher(ctx, e.Link, 250*time.Millisecond)()
	}
	m := &measured{}
	done := make(chan struct{})
	wctx, cancel := context.WithCancel(ctx)
	go m.watch(wctx, e, done)
	fmt.Fprintln(out, "READY")
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
wait:
	for {
		select {
		case <-ctx.Done():
			break wait
		case <-tick.C:
			if m.sessions > 0 && !m.last.IsZero() && time.Since(m.last) > o.idle {
				break wait
			}
		}
	}
	cancel()
	<-done
	doc.Results = []report.Entry{m.entry(template(o, c, layer, "device"))}
	finish(doc)
	if err := report.Write(o.out, doc); err != nil {
		fmt.Fprintln(errw, "writing the file:", err)
		return exitUsage
	}
	fmt.Fprintln(out, "WROTE "+o.out)
	if !doc.Results[0].Valid {
		fmt.Fprintln(errw, "invalid:", *doc.Results[0].InvalidReason)
		return exitInvalid
	}
	return exitOK
}
