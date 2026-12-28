# Getting started

A lamp and an app on one computer, over UDP, both in Go. You write a `.proto`, generate the code for both sides, and run them.

You need `protoc`, `protoc-gen-go`, `protoc-gen-link` on your `PATH`, and Go. See [Install](install.md). The folder `lamp` sits beside the checkouts:

```text
embedded/
  link/  runtime-cpp/  runtime-go/
  lamp/
```

## The service

Make `lamp/proto/acme/lamp/v1/lamp.proto`. The lamp reports its level (a topic) and the app sets the brightness (a call).

```proto
syntax = "proto3";

package acme.lamp.v1;

import "google/protobuf/empty.proto";

option go_package = "example.test/lamp/gen/acme/lamp/v1;lampv1";

// A lamp that a phone or a server can switch.
service Lamp {
  // The lamp reports how bright it is.
  rpc PublishLevel(PublishLevelRequest) returns (google.protobuf.Empty);
  // The app sets the brightness; the lamp answers with what it set.
  rpc SetBrightness(SetBrightnessRequest) returns (SetBrightnessResponse);
}

message PublishLevelRequest {
  int32 percent = 1;
}

message SetBrightnessRequest {
  int32 percent = 1;
}

message SetBrightnessResponse {
  int32 percent = 1;
}
```

Make `lamp/link.yaml`. A method that returns `google.protobuf.Empty` is a call unless a rule says `topic`.

```yaml
version: v1
max_message: 64
methods:
  - match: "acme.lamp.v1.Lamp.PublishLevel"
    kind: topic
    direction: device_to_host
  - match: "acme.lamp.v1.Lamp.SetBrightness"
    kind: call
    deadline_ms: 2000
```

## Generate the code

Run it once for each side. The device gets the members it serves, the app the ones it calls. The first run writes `link.lock`, which keeps the ids stable as the service grows. Copy it next to `link.yaml` and commit it.

```sh
cd lamp
mkdir -p gen gen-device
protoc -I proto --go_out=. --go_opt=module=example.test/lamp --link_out=gen \
  --link_opt=target=go,api=service,role=host,config=link.yaml,lock=link.lock \
  proto/acme/lamp/v1/lamp.proto
cp gen/link.lock link.lock
protoc -I proto --link_out=gen-device \
  --link_opt=target=go,api=service,role=device,config=link.yaml,lock=link.lock \
  proto/acme/lamp/v1/lamp.proto
```

```text
gen/acme/lamp/v1/lamp.pb.go              the messages
gen/acme/lamp/v1/link/lamp.link.go       the app side
gen/link/link.table.go                   the table of names, ids and sizes
gen-device/acme/lamp/v1/link/lamp.link.go
gen-device/link/link.table.go            the same table, for the device
```

> [!TIP]
> `protoc` does not create its output folders, hence the `mkdir`. The [plugin README](https://github.com/the-protobuf-project/link/blob/main/plugin/README.md) has every option.

The `option go_package` of the proto gives the import path of the messages, so it must match the module you make below.

## The device

```go
// lamp/device/main.go: serves SetBrightness and publishes its level.
package main

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	lampv1 "example.test/lamp/gen/acme/lamp/v1"
	lamplink "example.test/lamp/gen-device/acme/lamp/v1/link"
	table "example.test/lamp/gen-device/link"
	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/udp"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	l, err := udp.Connect(ctx, "127.0.0.1:4001", table.Config(link.NewConfig()), udp.WithLocal("127.0.0.1:4000"))
	if err != nil {
		fmt.Println("lamp:", err)
		os.Exit(1)
	}
	defer l.Close()
	lamp := lamplink.UseLamp(l)

	var level atomic.Int32
	_, _ = lamp.SetBrightness.Serve(func(ctx context.Context, q *lampv1.SetBrightnessRequest) (*lampv1.SetBrightnessResponse, error) {
		level.Store(q.Percent)
		fmt.Println("lamp: brightness set to", q.Percent)
		return &lampv1.SetBrightnessResponse{Percent: q.Percent}, nil
	})

	_ = l.WaitOpen(ctx)
	for ctx.Err() == nil {
		_ = lamp.PublishLevel.Publish(ctx, &lampv1.PublishLevelRequest{Percent: level.Load()})
		time.Sleep(500 * time.Millisecond)
	}
}
```

## The app

```go
// lamp/app/main.go: reads the lamp's level and sets its brightness.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	lampv1 "example.test/lamp/gen/acme/lamp/v1"
	lamplink "example.test/lamp/gen/acme/lamp/v1/link"
	table "example.test/lamp/gen/link"
	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/udp"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	l, err := udp.Connect(ctx, "127.0.0.1:4000", table.Config(link.NewConfig()), udp.WithLocal("127.0.0.1:4001"))
	if err != nil {
		fmt.Println("app:", err)
		os.Exit(1)
	}
	defer l.Close()
	lamp := lamplink.UseLamp(l)
	if err := l.WaitOpen(ctx); err != nil {
		fmt.Println("app: no session:", err)
		os.Exit(1)
	}

	levels, _ := lamp.PublishLevel.Subscribe(ctx)
	fmt.Println("app: level", (<-levels).Percent)

	reply, err := lamp.SetBrightness.Call(ctx, &lampv1.SetBrightnessRequest{Percent: 80})
	if err != nil {
		fmt.Println("app: SetBrightness failed:", err)
		os.Exit(1)
	}
	fmt.Println("app: lamp answered", reply.Percent)

	for i := 0; i < 2; i++ {
		fmt.Println("app: level", (<-levels).Percent)
	}
}
```

`table.Config` fills in what depends on the service: channels, the largest payload, names, digests and the protobuf codec. The two programs cross their ports: each binds one and names the other's.

## Run

Make the module, point it at the checkout, and start both programs.

```sh
go mod init example.test/lamp
go mod edit -require=github.com/the-protobuf-project/runtime-go/link@v0.0.0 \
            -replace=github.com/the-protobuf-project/runtime-go/link=../runtime-go/link
go mod tidy
go run ./device &
go run ./app
```

```text
app: level 0
app: lamp answered 80
app: level 80
app: level 80
```

The device prints one line, and stops after eight seconds:

```text
lamp: brightness set to 80
```

> [!TIP]
> To use another wire, change the `udp.Connect` line on both sides. [API](api.md#open-a-wire) has one line for each.

> [!NOTE]
> Not tried: `go mod tidy` with a network. It ran from a module cache with `GOPROXY=off`. Not tried: Linux.

## Both ends in one process

For a test, put both ends on a wire in memory and replace `udp.Connect` by `memory.Connect`. [Examples](../../examples/README.md#the-lamp) holds the whole program and its output.

## A device in C++

The device here is Go. For a device in C++ that the same app talks to, follow [A device in C++](https://github.com/the-protobuf-project/link/blob/main/docs/guides/getting-started.md#a-device-in-c) in the link guide. Its app is Go too.

## Next

- [API](api.md): the wires, errors and events, and the ids by hand.
- [Calls and streams](https://github.com/the-protobuf-project/link/blob/main/docs/guides/calls.md): publish, call, stream, reconnect.
- [Examples](../../examples/README.md): the lamp over memory, and the starter, a host and a device with a stream.
