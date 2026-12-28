# Examples

Two things live here: the starter, a host and a device in Go with their generated code (a module of its own), and the lamp, a service of your own written from nothing. This file holds the long walk of the lamp. The short version is in the [README of this runtime](../README.md#quick-start).

Output below was run on 2026-12-28, in a scratch module that points at a copy of this folder.

## The lamp

The generator `protoc-gen-link` turns a service into typed Go code: ids, channels, deadlines and one member for each method. The payloads are the ordinary messages of `protoc-gen-go`. The example is a lamp: the device publishes its state, the host sets the brightness.

`proto/acme/lamp/v1/lamp.proto`:

```proto
syntax = "proto3";

package acme.lamp.v1;

option go_package = "example.com/lamp/gen/acme/lamp/v1;lampv1";

// A lamp on a device. The device reports its state; the host sets the brightness.
service Lamp {
  // The device publishes its state. The host sends no answer.
  rpc PublishState(PublishStateRequest) returns (PublishStateResponse);

  // The host sets the brightness; the device answers with the value it uses.
  rpc SetBrightness(SetBrightnessRequest) returns (SetBrightnessResponse);
}

// The state of the lamp.
message State {
  // True when the lamp is lit.
  bool on = 1;
  // Brightness in percent, 0 to 100.
  uint32 percent = 2;
}

// A state to publish.
message PublishStateRequest {
  // The state.
  State state = 1;
}

// Never sent: a topic has no reply on the wire.
message PublishStateResponse {}

// The brightness to set.
message SetBrightnessRequest {
  // Percent, 0 to 100.
  uint32 percent = 1;
}

// The brightness now in use.
message SetBrightnessResponse {
  // Percent, 0 to 100.
  uint32 percent = 1;
}
```

`link.yaml` says which method is a topic and which is a call (the full rules are in [`docs/generator.md`](https://github.com/the-protobuf-project/link/blob/main/docs/generator.md)):

```yaml
version: v1
max_message: 64
services:
  - match: "acme.lamp.v1.Lamp"
methods:
  - match: "acme.lamp.v1.Lamp.PublishState"
    kind: topic
    direction: device_to_host
  - match: "acme.lamp.v1.Lamp.SetBrightness"
    kind: call
    deadline_ms: 2000
```

Build the generator once, then generate. The payloads come first, then the Link code for each role. The module is `example.com/lamp`, in a folder next to the `runtime-go` and `link` checkouts (that is what `../link` and `../runtime-go` mean here). Make the module as in [Install](../docs/guides/install.md#add-the-library-to-your-project), with `go mod init example.com/lamp`, and put the program below in `main.go`:

```sh
(cd ../link/plugin && cargo build --release)
PLUGIN=../link/plugin/target/release/protoc-gen-link

mkdir -p gen linkhost linkdevice
protoc -I proto --go_out=gen --go_opt=paths=source_relative acme/lamp/v1/lamp.proto
protoc --plugin=protoc-gen-link=$PLUGIN -I proto --link_out=linkhost \
       --link_opt=target=go,config=link.yaml,lock=link.lock,role=host acme/lamp/v1/lamp.proto
cp linkhost/link.lock link.lock        # the first run writes the lock; keep it and commit it
protoc --plugin=protoc-gen-link=$PLUGIN -I proto --link_out=linkdevice \
       --link_opt=target=go,config=link.yaml,lock=link.lock,role=device acme/lamp/v1/lamp.proto
```

The plugin has no dependencies, so the build needs no network. Neither `protoc` command prints anything. They write:

```text
gen/acme/lamp/v1/lamp.pb.go                     the messages
linkhost/acme/lamp/v1/link/lamp.link.go          the service object of the host (Subscribe, Call)
linkhost/link/link.table.go                      the table: ids, digests, Config, Check
linkdevice/acme/lamp/v1/link/lamp.link.go        the service object of the device (Publish, Serve)
linkdevice/link/link.table.go
link.lock                                        the ids; it keeps them stable when the service grows
```

`link.lock` also lands in each output folder; the two copies are the same. The `option go_package` of the proto gives the import path of the messages, so it must match the module.

Use it. This program holds both ends on a wire in memory; to use a real wire, replace `memory.Connect` by `udp.Connect` and so on:

```go
package main

import (
	"context"
	"fmt"
	"time"

	lampv1 "example.com/lamp/gen/acme/lamp/v1"
	devicelamp "example.com/lamp/linkdevice/acme/lamp/v1/link"
	devicetable "example.com/lamp/linkdevice/link"
	hostlamp "example.com/lamp/linkhost/acme/lamp/v1/link"
	hosttable "example.com/lamp/linkhost/link"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// The two ends of one wire in memory. Over a real wire, use udp.Connect here.
	wire := memory.NewWire()
	defer wire.Close()
	devEnd, err := memory.Connect(ctx, wire.A(), devicetable.Config(link.NewConfig()))
	check(err)
	hostEnd, err := memory.Connect(ctx, wire.B(), hosttable.Config(link.NewConfig()))
	check(err)
	defer devEnd.Close()
	defer hostEnd.Close()
	check(devEnd.WaitOpen(ctx))
	check(hostEnd.WaitOpen(ctx))

	device := devicelamp.UseLamp(devEnd)
	host := hostlamp.UseLamp(hostEnd)

	// The device answers SetBrightness.
	stop, err := device.SetBrightness.Serve(func(_ context.Context, q *lampv1.SetBrightnessRequest) (*lampv1.SetBrightnessResponse, error) {
		return &lampv1.SetBrightnessResponse{Percent: q.Percent}, nil
	})
	check(err)
	defer stop()

	// The host listens for states, then sets the brightness.
	states, err := host.PublishState.Subscribe(ctx)
	check(err)
	reply, err := host.SetBrightness.Call(ctx, &lampv1.SetBrightnessRequest{Percent: 40})
	check(err)
	fmt.Println("host: brightness is now", reply.Percent)

	// The device reports its state.
	check(device.PublishState.Publish(ctx, &lampv1.PublishStateRequest{State: &lampv1.State{On: true, Percent: 40}}))
	s := <-states
	fmt.Println("host: state on =", s.State.On, "percent =", s.State.Percent)

	// The table of the two ends is the same: Check says so.
	fmt.Println("host: table check:", hosttable.Check(hostEnd))
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}
```

```text
host: brightness is now 40
host: state on = true percent = 40
host: table check: <nil>
```

`table.Config` fills in what depends on the service: channels, largest payload, names, digests and the protobuf codec. `table.Check` says whether the peer agreed the whole table. A device in C, C++ or Kotlin generated from the same `.proto` and `link.lock` meets this host.

## The starter

```sh
cd examples && go test ./...
```

The starter is the Thermometer service of the link repository: a topic, a call and a server stream. `starter_host` runs eight phases against a device and ends with `host: all 8 phases passed`. Over UDP its Go host ran against the C device. The device refuses a value outside its contract (a reporting interval below 100 ms or above 60 s, a replay outside 1 to 60) with `INVALID_ARGUMENT`; over UDP the Go host ran against the C device before these limits existed. Over MQTT see [`mqtt`](../mqtt/README.md).

### A server stream

`ExampleCallServerStream`. A reader that stops stops the writer.

```go
replay := link.Method{ID: 34, Channel: 3}
stop, _ := link.ServeServerStream[[]byte, []byte](b, replay, func(ctx context.Context, _ []byte, out *link.Sender[[]byte]) error {
    for _, v := range []string{"21.40", "21.45", "21.50"} {
        if err := out.Send(ctx, []byte(v)); err != nil {
            return err
        }
    }
    return nil
})
st, _ := link.CallServerStream[[]byte, []byte](ctx, a, replay, []byte("3"))
defer st.Close()
for item, err := range st.All(ctx) {
    fmt.Println(string(item), err) // 21.40 <nil>, 21.45 <nil>, 21.50 <nil>
}
```
