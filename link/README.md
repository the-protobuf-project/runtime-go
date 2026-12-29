<p align="center">
  <img src="docs/assets/logo.svg" alt="Link" width="140">
</p>

<h1 align="center">Link for Go</h1>

<p align="center">
  Typed messages and calls between a device and anything else.<br>
  The Go side: a backend, a tool or an app on a computer.
</p>

<p align="center">
  <a href="#link-for-go"><img src="https://img.shields.io/badge/status-in%20development-DB4236" alt="Status: in development"></a>
  <a href="#install"><img src="https://img.shields.io/badge/homebrew-with%20first%20release-FCC005" alt="Homebrew: with the first release"></a>
  <a href="#install"><img src="https://img.shields.io/badge/go-1.26.4%2B-4186F5" alt="Go 1.26.4 or newer"></a>
  <a href="docs/guides/install.md"><img src="https://img.shields.io/badge/platforms-macOS-4186F5" alt="Platforms: macOS"></a>
  <a href="#wires"><img src="https://img.shields.io/badge/wires-UDP%20%7C%20serial%20%7C%20MQTT%20%7C%20CAN%20%7C%20memory-0F9C58" alt="Wires: UDP, serial, MQTT, CAN, memory"></a>
  <a href="../LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache 2.0"></a>
  <!-- Enable when the first release exists:
  <a href="https://github.com/the-protobuf-project/runtime-go/releases"><img src="https://img.shields.io/github/v/release/the-protobuf-project/runtime-go" alt="Latest release"></a>
  <a href="https://github.com/the-protobuf-project/runtime-go/actions/workflows/ci.yml"><img src="https://github.com/the-protobuf-project/runtime-go/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://pkg.go.dev/github.com/the-protobuf-project/runtime-go/link"><img src="https://pkg.go.dev/badge/github.com/the-protobuf-project/runtime-go/link.svg" alt="Go reference"></a>
  -->
</p>

> [!WARNING]
> **Link is under development.** Nothing is released yet, and names and formats can still change. Do not use it in a product.

Write a `.proto`. Link generates the Go code for your side and carries the messages over UDP, serial, MQTT or CAN.

## Install

```sh
brew install go protobuf protoc-gen-go
brew install --cask the-protobuf-project/tap/protoc-gen-link
```

> [!NOTE]
> The Homebrew package comes with the first release. Until then, [build it from source](https://github.com/the-protobuf-project/link/blob/main/docs/guides/install.md#build-from-source).

Then add this library from a checkout beside your project ([guide](docs/guides/install.md)):

```sh
go mod edit -require=github.com/the-protobuf-project/runtime-go/link@v0.0.0 \
            -replace=github.com/the-protobuf-project/runtime-go/link=../runtime-go/link
```

| You want | Do this |
| --- | --- |
| A Go app or backend | The lines above |
| A device to talk to | Build it with [runtime-cpp](https://github.com/the-protobuf-project/runtime-cpp) ([guide](https://github.com/the-protobuf-project/link/blob/main/docs/guides/getting-started.md#a-device-in-c)) |
| An ESP32-S3 | [ESP32-S3 guide](https://github.com/the-protobuf-project/link/blob/main/docs/guides/esp32.md) |

## Quick start

**1. Describe the service** in `proto/acme/lamp/v1/lamp.proto`:

```proto
// A lamp that a phone or a server can switch.
service Lamp {
  // The lamp reports how bright it is.
  rpc PublishLevel(PublishLevelRequest) returns (google.protobuf.Empty);
  // The app sets the brightness; the lamp answers with what it set.
  rpc SetBrightness(SetBrightnessRequest) returns (SetBrightnessResponse);
}
```

**2. Say what is a report and what is a call** in `link.yaml`:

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

**3. Generate the code** for the app side. `protoc-gen-go` writes the messages, `protoc-gen-link` the typed calls. Commit `link.lock`: it keeps the ids stable.

```sh
mkdir -p gen
protoc -I proto --go_out=. --go_opt=module=example.test/lamp --link_out=gen \
  --link_opt=target=go,api=service,role=host,config=link.yaml,lock=link.lock \
  proto/acme/lamp/v1/lamp.proto
cp gen/link.lock link.lock
```

**4. Use it.** This is the app in Go:

```go
l, err := udp.Connect(ctx, "127.0.0.1:4000", table.Config(link.NewConfig()), udp.WithLocal("127.0.0.1:4001"))
lamp := lamplink.UseLamp(l)
levels, _ := lamp.PublishLevel.Subscribe(ctx)
reply, err := lamp.SetBrightness.Call(ctx, &lampv1.SetBrightnessRequest{Percent: 80})
```

To use another wire, change the `Connect` line. The complete app and the device are in [Getting started](docs/guides/getting-started.md).

## Wires

| Wire | Open it | Tried on |
| --- | --- | --- |
| UDP | `udp.Connect`, `udp.Listen` | A computer, with a Go and a C device |
| Serial, USB | `serial.Connect` | A computer, through a pty |
| MQTT 5 | `mqtt.Connect`, `mqtt.Listen` ([more](mqtt/README.md)) | A computer, with a test broker |
| CAN | `can.Connect` ([more](can/README.md)) | Simulated: no bus yet |
| Memory | `memory.Connect` | A computer |

`Connect` opens the wire and owns it. `Use` takes one you already hold and never closes it. Bluetooth works over a client that your program brings ([`bluetooth`](bluetooth/doc.go)): no Bluetooth stack is built in, and it has not run on a radio.

## Guides

| Guide | What you do |
| --- | --- |
| [Install](docs/guides/install.md) | Build, test and add the library |
| [Getting started](docs/guides/getting-started.md) | Run a lamp and an app on one computer |
| [API](docs/guides/api.md) | Wires, options, errors, events, and ids by hand |
| [Transports](https://github.com/the-protobuf-project/link/blob/main/docs/guides/transports.md) | What works in which language |
| [Calls and streams](https://github.com/the-protobuf-project/link/blob/main/docs/guides/calls.md) | Publish, call, stream, reconnect |
| [ESP32-S3](https://github.com/the-protobuf-project/link/blob/main/docs/guides/esp32.md) | Put the device on a board |
| [Encryption](https://github.com/the-protobuf-project/link/blob/main/docs/guides/encryption.md) | Protect a link with a shared key |
| [Firmware updates](https://github.com/the-protobuf-project/link/blob/main/docs/guides/updates.md) | Send new firmware to a device |
| [Tracing](https://github.com/the-protobuf-project/link/blob/main/docs/guides/tracing.md) | See where the time of a call goes |
| [Troubleshooting](https://github.com/the-protobuf-project/link/blob/main/docs/guides/troubleshooting.md) | Common errors and their fixes |

> [!CAUTION]
> Encryption has had no independent security review. It is off by default.

## Benchmarks

<!-- bench-tables:begin -->
No result file yet, and no board run yet. Known issue: link#22 (`mqtt`).
<!-- bench-tables:end -->

The first results are being measured. [How we measure](https://github.com/the-protobuf-project/link/blob/main/docs/benchmarks.md).

## Reference

[Wire specification](https://github.com/the-protobuf-project/link/blob/main/docs/spec.md) · [Generator](https://github.com/the-protobuf-project/link/blob/main/docs/generator.md) · [Test vectors](testdata/vectors/README.md) · [Examples](examples/README.md)

## License

[Apache 2.0](../LICENSE)
