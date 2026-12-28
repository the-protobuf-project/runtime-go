package main

import (
	"context"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/baseline"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/cells"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
)

// isBaseline reports whether the layer is one of the baselines outside Link.
func isBaseline(layer string) bool {
	return layer == "grpc" || layer == "connect" || layer == "mqtt_plain"
}

// baselineCell is the cell of an echo case at a baseline layer. The baselines run in one process (role both): grpc and connect on
// loopback_h2, mqtt_plain on mqtt through the broker. They have no unit size, no encode and decode time and no byte count.
func baselineCell(o *options, c cells.Case, layer string) runner.Cell {
	e := template(o, c, layer, "both")
	e.Transport, e.Label, e.UnitBytes, e.ReadingPeriod = "loopback_h2", "host", 0, 0
	open := func(ctx context.Context) (*runner.Session, error) { return baseline.GRPC(ctx, c.N) }
	switch layer {
	case "connect":
		open = func(ctx context.Context) (*runner.Session, error) { return baseline.Connect(ctx, c.N) }
	case "mqtt_plain":
		e.Transport = "mqtt"
		open = func(ctx context.Context) (*runner.Session, error) { return baseline.MQTTPlain(ctx, o.broker, c.N) }
	}
	notes := []string{"baseline outside Link: the same EchoData call and sizes on the same machine; no Link counters, no byte count, encode and decode not taken"}
	if layer == "mqtt_plain" {
		notes = append(notes, "plain MQTT through the broker of the Link cells: QoS 1, topics to-device and from-device under tpp/bench, host and device in this process on two connections, the version-1 frame of streams/mqtt inside the number")
	} else {
		notes = append(notes, "server and client are in this process, one connection, HTTP/2 without TLS on 127.0.0.1; allocations count both")
	}
	return runner.Cell{Entry: e, Open: open, BytesPerOp: c.BytesPerOp(), Notes: notes}
}

// baselineInfo is the entry of software.baseline for a layer: the library, its version and how its service code was made.
func baselineInfo(o *options, layer string) report.Baseline {
	_, ver := buildSettings()
	switch layer {
	case "grpc":
		return report.Baseline{Layer: layer, Name: "google.golang.org/grpc", Version: ver("google.golang.org/grpc"),
			Generator: "none: the grpc.ServiceDesc of the unary method EchoData is written by hand, as protoc-gen-go-grpc writes it"}
	case "connect":
		return report.Baseline{Layer: layer, Name: "connectrpc.com/connect", Version: ver("connectrpc.com/connect"),
			Generator: "none: connect.NewUnaryHandler and connect.NewClient are called by hand"}
	}
	return report.Baseline{Layer: layer, Name: "runtime-go streams/mqtt (paho.golang " + ver("github.com/eclipse/paho.golang") + ")",
		Version: "runtime-go@" + o.runtimeCommit, Generator: "none: Encoded payloads, no generated code"}
}

// checkBaseline refuses what a baseline does not run: a stream, a background reading, and 8 in flight over MQTT.
func checkBaseline(o *options, c cells.Case, layer string) error {
	switch {
	case c.Kind != cells.Echo || c.Reading:
		return fmt.Errorf("the baseline %s runs echo.N only, not %s", layer, c.Name())
	case layer == "mqtt_plain" && o.inFlight != 1:
		return fmt.Errorf("the baseline mqtt_plain is taken at 1 in flight only")
	}
	return nil
}
