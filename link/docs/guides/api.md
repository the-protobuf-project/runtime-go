# API

What the Go runtime has that you reach for: the wires, the generated service, errors and events, and the ids by hand. Publish, call, streams and reconnects are in [Calls and streams](https://github.com/the-protobuf-project/link/blob/main/docs/guides/calls.md). The whole contract is in [the API reference](https://github.com/the-protobuf-project/link/blob/main/docs/api.md).

## Packages

Import path: `github.com/the-protobuf-project/runtime-go/link`, then:

| Package | What it is |
| --- | --- |
| `link` | The link: `Topic`, `Method`, `Publish`, `Subscribe`, `Serve`, `Call`, the streams, `Config` |
| `link/udp`, `link/serial`, `link/mqtt`, `link/can`, `link/memory` | The wires |
| `link/bluetooth` | Bluetooth over a client that your program brings; no Bluetooth stack is built in |
| `link/codec/protobuf` | The codec of generated code |
| `link/crypto` | The crypto of [encryption](https://github.com/the-protobuf-project/link/blob/main/docs/guides/encryption.md) |
| `link/trace` | The recorder and the join of [tracing](https://github.com/the-protobuf-project/link/blob/main/docs/guides/tracing.md) |
| `link/core`, `link/wire`, `link/transport` | The state machine, the bytes, and what Link needs of a wire |
| `link/telemetry`, `link/examples` | Modules of their own |
| `link/cmd/linkpeer` | The peer of the interop tests |

## Open a wire

`Connect` dials and owns what it opens. `Use` takes a socket, port or end that you made, and never closes it. After that the code is the same.

```go
l, err := udp.Connect(ctx, "192.0.2.7:4000", cfg, udp.WithLocal(":4001"))   // a backend serving many devices: udp.Listen, then Accept
l, err := serial.Connect(ctx, "/dev/cu.usbmodem1101", cfg, serial.WithBaud(115200))
l, err := can.Connect(ctx, "can0", cfg, can.WithIDs(0x120, 0x121))          // SocketCAN, Linux only
l, err := memory.Connect(ctx, memory.NewWire().A(), cfg)                    // two ends in one process

dev, err := mqtt.Connect(ctx, cfg, mqtt.WithBroker("tcp://127.0.0.1:1883"), mqtt.WithDeviceID("dev-001"))
host, err := mqtt.Listen(ctx, cfg, mqtt.WithBroker("tcp://127.0.0.1:1883"), mqtt.WithDevices("dev-001"))
l, err := host.Open("dev-001")        // or: l, id, err := host.Accept(ctx)
```

The lines of serial, CAN and MQTT compile (`go vet`). The MQTT lines ran against the test broker in [`mqtt`](../../mqtt/README.md); the CAN lines ran on the simulated bus in [`can`](../../can/README.md).

> [!NOTE]
> Not tried: a real serial port (the tests use a pty), SocketCAN and slcan adapters, TLS, and any MQTT broker but the test one. This runtime has never run against a board; the board runs in the [ESP32-S3 guide](https://github.com/the-protobuf-project/link/blob/main/docs/guides/esp32.md) used a C++ program on the computer.

Options you will meet:

| Wire | Options |
| --- | --- |
| UDP | `WithLocal` binds the local address |
| Serial | `WithBaud`, `WithMTU`, `WithRTSCTS` |
| MQTT | `WithBroker`, `WithDeviceID`, `WithDevices`, `WithPrefix`, `WithCredentials`, `WithTLS`, `WithReconnect`, `WithTimeout` |
| CAN | `WithIDs`, `WithExtended`, `WithFD`, `WithBitRate`, `WithRecovery` |
| Memory | `NewWire` with `WithImpairment`: drop, repeat, reorder, delay and corrupt units from a seed |

`mqtt.Connect` returns at once and keeps trying. With no broker, `WaitOpen` ends with `context deadline exceeded`.

## The generated service

`protoc-gen-link` writes a table package and a service package for each side. `UseLamp(l)` gives an object with one member for each method:

| Member | Side | What it does |
| --- | --- | --- |
| `Subscribe(ctx)` | Receiver of a topic | A channel of typed messages, closed when `ctx` ends |
| `Publish(ctx, msg)` | Sender of a topic | Returns when the peer has the message, if the topic is acknowledged |
| `Serve(handler)` | Server of a call | Returns the function that stops serving |
| `Call(ctx, req)` | Caller | Returns the reply, or a [status error](#errors) |

`table.Config(link.NewConfig())` fills in channels, names, digests and the codec. `table.Check(l)` says whether the peer agreed the whole table: it printed `<nil>` for two ends of one service.

## Deadlines

A call sends one deadline to the peer: the deadline of the context, else `Method.Deadline`, else `Config.Deadline`. Cancelling the context sends a CANCEL.

## Errors

A status other than OK is a `*link.StatusError`, and every error answers `errors.Is`.

| Test | Means | Status |
| --- | --- | --- |
| `context.DeadlineExceeded` | No reply in time | 4 |
| `link.ErrUnavailable` | The session was lost | 14 |
| `link.ErrUnimplemented` | The peer has no such id or handler | 12 |
| `link.ErrResourceExhausted` | The peer stayed busy | 8 |
| `link.ErrFailedPrecondition` | The peer answered NOT_OPEN | 9 |
| `link.ErrNotOpen` | Not open yet: call `l.WaitOpen` first | local |
| `link.ErrUnknownID` | The two tables differ, or the id is retired | local |
| `link.ErrTooLarge` | The payload is above the peer's `max_message` | local |
| `link.ErrClosed` | The link was closed | local |

A local error means nothing was sent. The text of a status error is `link: call ended with status 12`.

## Events

`l.Events()` is a channel of `link.Event`. A slow reader can miss one: `l.State` has the facts.

| Event | Means |
| --- | --- |
| `EventOpen` | The session is open; `Count` is the agreed number of ids |
| `EventSessionLost` | `Cause` says why; calls in flight ended `UNAVAILABLE` |
| `EventNamesDiffer`, `EventSchemasDiffer` | The tables or the schemas differ; with names that differ, no application id works |
| `EventSetupRefused` | The session stays established and never opens; `Status` says why |
| `EventSecurityRefused`, `EventSecurityDiffers` | A handshake was refused, or one end is protected and the other is not |
| `EventIncompatible`, `EventNoCommonCodec` | No common version, or no common codec |
| `EventTransportFault` | The wire failed; the next `Up` starts a new session |
| `EventTraceFault` | The trace hook panicked; the link goes on |

## Ids by hand

The generator writes ids, channels and the table for you. This pair writes them by hand, with `[]byte` as the payload. The device serves one call, `interval`, and publishes a reading at that interval. The host sets the interval and prints three readings. Make the folders `first/shared`, `first/device` and `first/host`.

`first/shared/shared.go`:

```go
// Package shared holds what the device and the host must agree on.
package shared

import (
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

// Both ends use the same ids, channels and configuration.
var (
	Reading  = link.Topic{ID: 32, Channel: 1, Acknowledged: true}
	Interval = link.Method{ID: 33, Channel: 2, Deadline: 2 * time.Second}
)

func Config() link.Config {
	return link.NewConfig(link.WithNames(link.Names{Count: 2}, 0)) // the ids 32 and 33 exist
}
```

`first/device/main.go`:

```go
// The device: serves "interval" and publishes a reading at that interval.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"time"

	"example.com/first/shared"
	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/udp"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	l, err := udp.Connect(ctx, "127.0.0.1:4000", shared.Config())
	if err != nil {
		fmt.Println("device: connect:", err)
		os.Exit(1)
	}
	defer l.Close()

	var interval atomic.Int64 // milliseconds; 0 means do not publish
	unserve, err := link.Serve[[]byte, []byte](l, shared.Interval, func(_ context.Context, q []byte) ([]byte, error) {
		ms, err := strconv.Atoi(string(q))
		if err != nil || ms < 10 {
			return nil, link.ErrInvalidArgument
		}
		interval.Store(int64(ms))
		fmt.Println("device: interval is now", ms, "ms")
		return q, nil
	})
	if err != nil {
		fmt.Println("device: serve:", err)
		os.Exit(1)
	}
	defer unserve()

	if err := l.WaitOpen(ctx); err != nil {
		fmt.Println("device: open:", err)
		os.Exit(1)
	}
	fmt.Println("device: session open")

	for n := 0; ctx.Err() == nil; {
		ms := interval.Load()
		if ms == 0 {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		reading := fmt.Sprintf("%.2f", 21.50+0.01*float64(n))
		if err := link.Publish(ctx, l, shared.Reading, []byte(reading)); err != nil {
			fmt.Println("device: publish:", err)
			if l.WaitOpen(ctx) != nil { // wait for the session to come back
				return
			}
			continue
		}
		fmt.Println("device: published", reading)
		n++
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}
```

`first/host/main.go`:

```go
// The other side: waits for the device, sets the interval, prints three readings.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"example.com/first/shared"
	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/udp"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ln, err := udp.Listen(ctx, "127.0.0.1:4000", shared.Config())
	if err != nil {
		fmt.Println("host: listen:", err)
		os.Exit(1)
	}
	defer ln.Close()

	l, err := ln.Accept(ctx) // the first datagram of a device makes its link
	if err != nil {
		fmt.Println("host: accept:", err)
		os.Exit(1)
	}
	defer l.Close()

	readings, err := link.Subscribe[[]byte](ctx, l, shared.Reading) // subscribe before the device publishes
	if err != nil {
		fmt.Println("host: subscribe:", err)
		os.Exit(1)
	}
	if err := l.WaitOpen(ctx); err != nil {
		fmt.Println("host: open:", err)
		os.Exit(1)
	}
	fmt.Println("host: session open")

	got, err := link.Call[[]byte, []byte](ctx, l, shared.Interval, []byte("100"))
	if err != nil {
		fmt.Println("host: call:", err)
		os.Exit(1)
	}
	fmt.Println("host: interval set to", string(got), "ms")

	for i := 0; i < 3; i++ {
		fmt.Println("host: reading", string(<-readings))
	}
}
```

Make the module, then run the device in one terminal and the host in another. Stop the device with Ctrl-C:

```sh
cd first
go mod init example.com/first
go mod edit -require=github.com/the-protobuf-project/runtime-go/link@v0.0.0 \
            -replace=github.com/the-protobuf-project/runtime-go/link=../runtime-go/link
go mod tidy
go run ./device     # terminal 1
go run ./host       # terminal 2
```

The host prints, and exits with 0:

```text
host: session open
host: interval set to 100 ms
host: reading 21.50
host: reading 21.51
host: reading 21.52
```

The device prints:

```text
device: session open
device: interval is now 100 ms
device: published 21.50
device: published 21.51
device: published 21.52
device: publish: link: not open
```

- `udp.Listen` and `Accept` make a link at the first datagram of a device. `Acknowledged: true` makes `Publish` return when the peer has the message.
- The host subscribes before it calls `interval`: a publish with no subscriber is answered `NO_HANDLER`.
- The last device line comes after the host has exited. The device waits in `WaitOpen` and goes on with the next host.

See also: [Install](install.md), [Getting started](getting-started.md).
