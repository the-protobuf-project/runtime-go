package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/cells"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/drivers"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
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
			if m.idleFor(o.idle) {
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
