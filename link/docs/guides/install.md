# Install

Homebrew first. Until the first release, build from source.

## Homebrew

```sh
brew install go protobuf protoc-gen-go
brew install --cask the-protobuf-project/tap/protoc-gen-link
```

> [!NOTE]
> Not tried: the cask does not exist yet. It comes with the first release, and the tap has no `protoc-gen-link` entry today. Use [Build from source](#build-from-source).

## Build from source

Write the branch once. Every command below reads these two lines.

```sh
LINK_REF=pairing      # branch or tag of link
GO_REF=feat/link      # branch or tag of runtime-go
```

Clone the repositories side by side. Then build the plugin: `protoc-gen-link` has no dependencies, so `cargo` alone builds it.

```sh
mkdir embedded && cd embedded
git clone -b "$LINK_REF" https://github.com/the-protobuf-project/link.git
git clone -b "$GO_REF"   https://github.com/the-protobuf-project/runtime-go.git
(cd link/plugin && cargo build --release)
export PATH="$PWD/link/plugin/target/release:$PATH"
```

> [!NOTE]
> Not tried: `git clone` from GitHub. The sources were taken from local checkouts at their latest commit.

| Tool | For | Seen here |
| --- | --- | --- |
| Go 1.26.4 or newer | The library | go1.27.5 darwin/arm64 |
| `protoc`, `protoc-gen-go` | Your own `.proto` | libprotoc 37.0, protoc-gen-go v1.36.12 |
| Rust with `cargo` | Building `protoc-gen-link` | cargo 1.100.1 |
| An MQTT 5 broker | MQTT only; a test broker is in this repository | |

## Build and test the library

```sh
cd runtime-go/link
go build ./...
go vet ./...
go test -short ./...
```

`go test -short` prints one line for each package:

```text
ok  	github.com/the-protobuf-project/runtime-go/link	18.468s
?   	github.com/the-protobuf-project/runtime-go/link/bluetooth	[no test files]
ok  	github.com/the-protobuf-project/runtime-go/link/can	15.277s
ok  	github.com/the-protobuf-project/runtime-go/link/can/isotp	0.319s
...
```

`go build` and `go vet` print nothing. `go test` without `-short` also runs the soak: 10,000 messages over a bad wire, in about a minute ([tests](../../testdata/vectors/README.md)).

## Add the library to your project

Nothing is published: no Go proxy tag. Use the checkout beside your project.

```sh
go mod edit -require=github.com/the-protobuf-project/runtime-go/link@v0.0.0 \
            -replace=github.com/the-protobuf-project/runtime-go/link=../runtime-go/link
go mod tidy
```

Import `github.com/the-protobuf-project/runtime-go/link` and a wire: `link/udp`, `link/serial`, `link/mqtt`, `link/can` or `link/memory`. [API](api.md) lists the packages.

## Platforms

The library is pure Go and is for macOS, Linux and Windows. `go vet ./...` passes for all three. The serial port of Windows is a name like `COM3`. SocketCAN is part of Linux; on macOS and Windows, use CAN through an slcan adapter on a serial port.

> [!NOTE]
> The tests run on macOS, Linux and Windows for every change ([`link.yml`](../../../.github/workflows/link.yml)). Not tried: a real serial port on Windows, where the tests use a named pipe.

## A device in C++

The device end is [runtime-cpp](https://github.com/the-protobuf-project/runtime-cpp). Clone it beside the others, with the `LINK_REF` branch. The [link guide](https://github.com/the-protobuf-project/link/blob/main/docs/guides/getting-started.md#a-device-in-c) runs a device in C++ against a Go app.

## Next

[Getting started](getting-started.md) runs a lamp and an app on one computer.
