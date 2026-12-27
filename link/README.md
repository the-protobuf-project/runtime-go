# Link

The Go runtime of [Link](https://github.com/the-protobuf-project/link): a small message link between a device and anything
else, over UDP, a serial line or a wire in memory. Packets, sessions, channels, acknowledged and best-effort messages, calls with
a deadline and a cancel, and streaming with credit, written in pure Go from `spec.md` for backend programs on macOS and Linux that
talk to devices. It passes the test vectors of the C, C++ and Kotlin runtimes and runs the interop tests against the C peer in both
roles. What is not built is [at the end](#what-is-not-built).

| Package | What it is | State |
| --- | --- | --- |
| [`link`](.) | The contract type `Link`, typed `Publish`, `Subscribe`, `Call`, `Serve` and the stream calls, `Config`, `Codec`, errors, events | built |
| [`link/core`](core) | The state machine of the spec: no goroutine, no clock, no I/O; the vectors drive it | built |
| [`link/wire`](wire) | The byte layer: CRC trailer, COBS, packets, message headers | built |
| [`link/transport`](transport) | What Link needs of a transport: the six facts, events, `Check` | built |
| [`link/memory`](memory) | Two ends of a wire in one process, with a seeded bad link | built |
| [`link/udp`](udp) | UDP datagrams: `Connect`, `Use`, `Listen` | built |
| [`link/serial`](serial) | A tty (UART, USB CDC, pty) on macOS and Linux | built |
| [`link/mqtt`](mqtt) | MQTT 5 through a broker (spec 4.7): `Connect` for a device, `Listen` for a host; the only package that imports an MQTT client (paho.golang) | built; no TLS, borrowed client or WebSocket test |
| [`link/codec/protobuf`](codec/protobuf) | The codec for `proto.Message`, codec id 1 | built |
| [`link/bluetooth`](bluetooth) | BLE central, the GATT profile of spec 4.6 | skeleton |
| [`link/can`](can) | SocketCAN and SLCAN | skeleton |
| [`link/examples`](examples) | The starter: a host, a device and the generated code, a module of its own | built |

## Installation

```bash
go get github.com/the-protobuf-project/runtime-go/link
```

The module needs `google.golang.org/protobuf` (the codec) and `golang.org/x/sys` (termios, for `serial`). Nothing else.

## Usage

**`Connect` dials and owns; `Use` takes what you built.** A transport package returns the contract type, so changing the
transport changes one line:

```go
import (
    "github.com/the-protobuf-project/runtime-go/link"
    "github.com/the-protobuf-project/runtime-go/link/udp"
)

l, err := udp.Connect(ctx, "192.0.2.7:4000", link.NewConfig()) // a link.Link; Close closes the socket
if err != nil { return err }
defer l.Close()
if err := l.WaitOpen(ctx); err != nil { return err }          // the session is OPEN
```

```go
conn, _ := net.Dial("udp", "192.0.2.7:4000")                   // a socket of your own
l, err := udp.Use(conn, link.NewConfig())                      // Link never closes it
```

The context of `Connect` covers dialing only. A link lives until `Close`, or until its transport fails for good, and one owner
goroutine runs it: every method of `Link` is safe for concurrent use. A call that has to wait for a free slot or for credit waits;
it never returns `WOULD_BLOCK`.

### Publish

A topic is an id (32 and above: the position in the table of names, plus 31) on a channel. Subscribe first; the subscription is
local, and a publish with no subscriber is answered `NO_HANDLER`:

```go
reading := link.Topic{ID: 32, Channel: 1, Acknowledged: true}
readings, _ := link.Subscribe[[]byte](ctx, l, reading) // closed when ctx ends
go func() { for r := range readings { fmt.Println(string(r)) } }()

err := link.Publish(ctx, l, reading, []byte("21.50")) // waits for the final ACK when Acknowledged
```

A best-effort publish is sent once and may be lost; an acknowledged one arrives once, in order per channel, and `Publish` returns
nil only when the peer has it. A subscriber that does not read makes the peer answer `BUSY`, so the publisher sends again, and after
nine tries the publish ends `RESOURCE_EXHAUSTED` (spec 6.6).

### Call

```go
interval := link.Method{ID: 33, Channel: 2, Deadline: 2 * time.Second}
got, err := link.Call[[]byte, []byte](ctx, l, interval, []byte("2000")) // *link.StatusError for a status other than OK

stop, _ := link.Serve[[]byte, []byte](l, interval, func(ctx context.Context, q []byte) ([]byte, error) { return q, nil })
```

The deadline of the context, else `Method.Deadline`, else `Config.Deadline`, is the `deadline_ms` of the REQUEST; cancelling the
context sends a CANCEL, and a handler sees why through `context.Cause`. A handler runs at most once per request.

### Stream

```go
st, _ := link.CallServerStream[[]byte, []byte](ctx, l, replay, []byte("10"))
defer st.Close()
for item, err := range st.All(ctx) { fmt.Println(string(item), err) } // each item taken grants room for the next
```

`OpenClientStream` and `OpenBidiStream` are the other two shapes, `ServeServerStream`, `ServeClientStream` and `ServeBidiStream` the
serving side. A reader that stops reading stops the writer: credit (`StreamWindow`, 1 to 15, default 4) returns only when an item is
taken. `NoStreaming` turns the feature off.

The examples of the package are compiled with its tests, and the ones over a wire in memory run: see `example_test.go`.

## Transports

| Package | Opens | Needs | Facts it states | Link adds |
| --- | --- | --- | --- | --- |
| `memory` | `Connect(ctx, wire.A(), cfg)`, `Use` | nothing; a `Wire` of your own, optionally with a seeded impairment | boundaries, integrity, ordered, reliable (an impairment lowers what it breaks) | nothing, or CRC, progress ACKs and the fragment window on a bad wire |
| `udp` | `Connect(ctx, "host:port", cfg)`, `Use(conn, cfg)`, `Listen` + `Accept` | a UDP socket; a unit of 24 to 1400 bytes (`WithMTU`), the same at both ends | boundaries | CRC trailer, progress ACKs, fragment window |
| `serial` | `Connect(ctx, "/dev/cu.usbmodem1101", cfg, serial.WithBaud(115200))`, `Use(tty, cfg)` | a tty on macOS or Linux; termios from `golang.org/x/sys/unix` | ordered | COBS frame, CRC trailer, progress ACKs, fragment window |
| `mqtt` | `Connect(ctx, cfg, mqtt.WithBroker("tcp://host:1883"), mqtt.WithDeviceID("dev-001"))` for a device; `Listen` + `Accept` for a host | an MQTT 5 broker; a unit of 20 to 65535 bytes (`WithUnitSize`, default 1100) cut to the broker's Maximum Packet Size | boundaries, integrity, ordered (not reliable) | progress ACKs, fragment window; no CRC, no frame |
| `bluetooth` | `Connect`, `Use(client)` | a BLE stack library, not chosen | | not built |
| `can` | `Connect` | spec section 4.7, not written | | not built |

`udp.Listen` is for a backend that devices send to: one port, one link for each device address, made at its first datagram.
A transport that requires a fact it lacks is refused by name (`transport.MissingError`): `udp.WithRequire(transport.Reliable)` fails.

## Errors

A status other than OK is a `*link.StatusError` (`Code`, `Op`, `Detail`) and answers `errors.Is`: `link.ErrUnavailable` (the session
was lost), `ErrUnimplemented` (unknown id, no handler), `ErrResourceExhausted` (the peer stayed BUSY), `ErrFailedPrecondition`,
`context.DeadlineExceeded` and `context.Canceled`. A local refusal sends nothing and is one of `ErrInvalidArgument`, `ErrNotOpen`,
`ErrUnknownID`, `ErrTooLarge`, `ErrNoCodec`, `ErrNotFound`, `ErrUnsupported`; `ErrClosed` follows `Close`. `Info()` has what the peer
sent (sizes, windows, agreed names, whether the schemas are equal), `Counters()` the 39 counters of spec 3.6 (35 on an off side), `Events()` the notices.

## Generated service code and the starter

`protoc-gen-link` (`plugin/` of the link repository) writes Go with `target=go`: a service object over a link, one member for each
method that the role of the run has, and a table unit with `Config`, which sets the names, the digests, the channels and the
largest payload:

```go
l, _ := udp.Connect(ctx, address, table.Config(link.NewConfig()))   // table is the generated link/link.table.go
thermo := thermolink.UseThermometer(l)                              // the generated service object
readings, _ := thermo.PublishReading.Subscribe(ctx)                 // <-chan *thermov1.PublishReadingRequest
reply, err := thermo.ConfigureReporting.Call(ctx, &thermov1.ConfigureReportingRequest{Interval: durationpb.New(100 * time.Millisecond)})
stream, _ := thermo.ReplayReadings.Call(ctx, &thermov1.ReplayReadingsRequest{Count: 10})
```

The payload messages are those of `protoc-gen-go`. [`examples`](examples) is a module of its own with the Thermometer service of
`examples/starter` of the link repository:

- `starter/generated/host` and `starter/generated/device`: the generated code of both roles, as committed copies. `go test ./starter`
  compares each file, byte for byte, with the golden file of the plugin (case `go_starter_host`, `go_starter_device`) and says which
  `cp` fixes a difference; it skips when the link repository is not next to this one (`TPP_LINK_REPO`).
- `_gen`: the payload messages (module `example.test/gen`, the import path of the generated code), made by `regen.sh` from the
  descriptor set of the starter; `regen.sh` runs protoc and protoc-gen-go again and compares (`--update` replaces the copy).
- `starter/host` and `starter/cmd/starter_host`: the host, `starter_host LOCAL_PORT REMOTE_PORT [REMOTE_HOST]`, eight phases (the
  session and the names; three readings; ConfigureReporting and the readings that follow; its edges; a replay with a consumer slower than
  the device; counts of 61 and 0 refused; a replay cancelled; a replay past its deadline), each followed by a line that begins with
  `host: `, the same lines as the C host of runtime-cpp.
- `starter/device`: a device on the generated role=device code; `go test ./starter` runs the host against it over a wire in memory.

```bash
(cd examples && go build -o starter_host ./starter/cmd/starter_host)
starter_device 4000 4001 &                 # the C device or the C++ device of runtime-cpp
./starter_host 4001 4000                   # exit 0: every check held
```

runtime-cpp runs this host against its C device and its C++ device over UDP (`cpp:cross_go_c_test` and `cpp:cross_go_test`, the binary named
by `TPP_STARTER_GO_HOST`).

## Configuration

`link.NewConfig(opts...)` takes the defaults of the spec: `WithMaxPacket`, `WithMaxMessage`, `WithChannels`, `WithSlots`,
`WithMaxCalls`, `WithFragWindow`, `WithStreamWindow`, `WithTimeouts`, `WithNames`, `WithCodecs`, `WithSubscribeBuffer`,
`WithDeadline`, `WithNonce`, `WithClock`, `WithSecurity`. Generated code sets the names, the digests and the sizes of its table. A configuration
that the core refuses is `ErrInvalidArgument`.

`FragWindow` is W of spec 6.1, the fragments that the peer may have outstanding; it is a setting and nothing derives it from the
facts of the transport, as in the C and Kotlin runtimes. On a transport that does not keep order a later fragment can arrive before
the first and is answered `BUSY` (spec 6.2); nine in a row end the message. Over the harsh bad wire of the soak the default of 8
measured 55 refusals in a run of 120 messages and a window of 1 none, and the soak of this module runs with 1 for that reason.

**Security.** `Config.Security` (`WithSecurity`) makes a link a required side of spec section 10 (pre-shared key, sealed packets); off by default. The application supplies the primitives (`core.Crypto`; `link/crypto` is a provider); a link never
falls back to plain packets (`docs/design-security.md`). **This is Link's own combination of published parts and needs an independent
review before a product relies on it** (spec section 10.8).

## Tests

- **Vectors.** `go test ./internal/vec` runs the 16 shared `.linkvec` files: 1,665 cases, **all pass, none skipped** (`docs/vector-status.md`);
  the Noise object also against the cacophony entry. Security also has negative tests, a fuzz target and two protected Go peers under the
  interop orchestrator; a protected C peer was not run (the C peer here has no security option).
- **Soak.** `go test ./` (without `-short`) runs 10,000 messages (acknowledged publishes, calls and stream items, both ways) over the
  harsh bad wire (10 per cent each of drop, repeat, reorder, delay and corruption), with the race detector, each delivered once and in
  order.
- **Interop with C.** The harness of runtime-cpp (`link/tests/interop`, `TPP_INTEROP_GO`) runs `cmd/linkpeer` with the C peer in both
  roles: 33 tests, all passing: lockstep over the mild, harsh and 24-byte links, a long run of 10,000 messages, byte-for-byte equal
  traces, the streaming scripts and, in real time, UDP on 127.0.0.1 with a restart.
- **The starter.** `cd examples && go test ./...`; the cross test above.
- `go vet`, `gofmt` and `golangci-lint` are clean.

## What is not built

- **Bluetooth** (`bluetooth`) and **CAN** (`can`): packages with their types and `ErrNotImplemented`; the first waits for a BLE library
  (not in the module cache), the second for section 4.7 of the spec.
- **The call id**: a call is cancelled by its context, and its numeric id is not exposed, as the C API exposes it.

## Diagrams wanted

Not drawn here; each is a brand-kit SVG with its `.diagram.ts` in `docs/assets`: the layers (wire, core, link, transports); the owner
goroutine with its channels; the open path of a session; a call with its deadline and cancel mapped to `deadline_ms` and CANCEL; credit
and consume on a stream; the starter (host, device, generated code, payload module).
