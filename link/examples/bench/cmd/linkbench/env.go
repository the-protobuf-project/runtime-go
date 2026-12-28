package main

import (
	"context"
	"fmt"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/drivers"
	dtab "github.com/the-protobuf-project/runtime-go/link/examples/bench/generated/device/link"
	htab "github.com/the-protobuf-project/runtime-go/link/examples/bench/generated/host/link"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// facts are the transport facts that Link sees, as the JSON names them (benchmarks-transports.md, section 1).
var facts = map[string][]string{
	"memory": {"boundaries", "integrity", "ordered", "reliable"}, "udp": {"boundaries"}, "serial": {"ordered"},
	"mqtt": {"boundaries", "integrity", "ordered"}, "can": {"boundaries", "ordered"},
}

// jsonTransport is the name of a transport in the result file.
func jsonTransport(t string) string {
	switch t {
	case "serial":
		return "serial_pty"
	case "can":
		return "can_udp"
	}
	return t
}

// label is the transport_label of a transport (benchmarks.md, section 6).
func label(t string) string {
	if t == "can" {
		return "simulated"
	}
	return "host"
}

// baseConfig is the configuration of the benchmarks (benchmarks.md, section 2): five channels, eight calls, four slots each way
// and the default stream window, with the packet size of the unit. The raw layer uses the raw codec. The variant trace_off sets no hook
// (as plain does, because the Go runtime has no switch that compiles the hook out), trace_empty an empty hook and trace_ring the recorder.
func baseConfig(unit int, raw bool, variant string) link.Config {
	cfg := link.NewConfig(link.WithMaxPacket(unit), link.WithChannels(5), link.WithMaxCalls(8), link.WithSlots(4, 4), link.WithStreamWindow(4))
	if raw {
		cfg.Codecs = []link.Codec{link.Raw}
	}
	switch variant {
	case "trace_empty": // a hook that does nothing
		link.WithTrace(trace.TracerFunc(func(trace.Event) {}), trace.DefaultMask)(&cfg)
	case "trace_ring": // the recorder of link/trace, which keeps the newest finished calls in a ring
		link.WithTrace(trace.NewRecorder(0, nil), trace.DefaultMask)(&cfg)
	}
	return cfg
}

// hostConfig and deviceConfig are the configurations with the table of each role.
func hostConfig(unit int, raw bool, variant string) link.Config {
	return htab.Config(baseConfig(unit, raw, variant))
}
func deviceConfig(unit int, raw bool, variant string) link.Config {
	return dtab.Config(baseConfig(unit, raw, variant))
}

// record is the configuration as the result file lists it. A timeout of 0 is the default of the core: 400 ms and 5 retries, or
// 2000 ms and 2 when both sides state the fact reliable (core/config.go).
func record(cfg link.Config, transport string) report.Config {
	ack, retries := 400, 5
	for _, f := range facts[transport] {
		if f == "reliable" {
			ack, retries = 2000, 2
		}
	}
	return report.Config{MaxPacket: cfg.MaxPacket, MaxMessage: cfg.MaxMessage, Channels: cfg.Channels, MaxCalls: cfg.MaxCalls,
		TxSlots: cfg.TxSlots, RxSlots: cfg.RxSlots, FragWindow: 8, StreamWindow: cfg.StreamWindow, AckTimeoutMS: ack,
		Retries: retries, TransportFacts: facts[transport]}
}

// side is how this process opens its end of a transport; pair is set only for memory, which opens both ends.
type side struct {
	open  drivers.Opener
	pair  func(h, d link.Config) (*drivers.End, *drivers.End, error)
	close func()
}

// hostSide returns the host's way to open the transport named in o.
func hostSide(o *options) (*side, error) {
	switch o.transport {
	case "memory":
		return &side{pair: func(h, d link.Config) (*drivers.End, *drivers.End, error) { return drivers.OpenMemory(o.unit, h, d) }, close: func() {}}, nil
	case "udp":
		return &side{open: drivers.UDP(o.bind, o.addr, o.unit), close: func() {}}, nil
	case "can":
		return &side{open: drivers.CAN(o.bind, o.addr, o.unit, true), close: func() {}}, nil
	case "serial":
		if o.addr == "" {
			return nil, fmt.Errorf("%w: a serial host needs --addr with the path of the tty", errUsage)
		}
		return &side{open: drivers.SerialHost(o.addr, o.unit), close: func() {}}, nil
	case "mqtt":
		return &side{open: drivers.MQTTHost(o.broker, o.device, o.prefix, o.unit), close: func() {}}, nil
	}
	return nil, fmt.Errorf("%w: no link transport %q", errUsage, o.transport)
}

// waitOpen waits up to ten seconds for the session to open.
func waitOpen(ctx context.Context, e *drivers.End) error {
	c, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return drivers.WaitOpen(c, e)
}
