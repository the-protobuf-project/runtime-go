package main

import (
	"context"
	"flag"
	"fmt"
	"io"

	"github.com/the-protobuf-project/runtime-go/link/examples/starter/host"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

const mqttUsage = "usage: starter_host [-case bounds] -mqtt tcp://HOST:PORT -device ID [-prefix tpp/link]"

// runMQTT is the program over a broker: the host serves the one device that the
// command line names, and runs the same eight phases as over UDP, or the case that name says.
func runMQTT(args []string, name string, out, errw io.Writer) int {
	fs := flag.NewFlagSet("starter_host", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	broker := fs.String("mqtt", "", "URL of the broker, tcp://HOST:PORT")
	prefix := fs.String("prefix", mqtt.DefaultPrefix, "first levels of the topics")
	device := fs.String("device", "", "device_id of the device")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || *broker == "" || !mqtt.ValidDeviceID(*device) || !mqtt.ValidPrefix(*prefix) {
		_, _ = fmt.Fprintln(errw, mqttUsage)
		return exitUsage
	}
	ctx, stop := context.WithTimeout(context.Background(), limit)
	defer stop()
	_, _ = fmt.Fprintln(out, "host: "+host.BannerMQTT(*broker, *prefix, *device))
	h, err := mqtt.Listen(ctx, host.Config(), mqtt.WithBroker(*broker), mqtt.WithPrefix(*prefix), mqtt.WithDevices(*device))
	if err != nil {
		_, _ = fmt.Fprintf(out, "host: cannot start: %v\n", err)
		return exitUsage
	}
	defer func() { _ = h.Close() }()
	l, err := h.Open(*device)
	if err != nil {
		_, _ = fmt.Fprintf(out, "host: cannot serve the device: %v\n", err)
		return exitFailed
	}
	err = runCase(ctx, name, l, out)
	if cerr := l.Close(); err == nil && cerr != nil {
		_, _ = fmt.Fprintf(out, "host: closing the link: %v\n", cerr)
	}
	if err != nil {
		return exitFailed
	}
	return 0
}
