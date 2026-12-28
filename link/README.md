# Link

The Go runtime of [Link](https://github.com/the-protobuf-project/link): a small message link between a device and anything
else, over UDP, a serial line, MQTT, a CAN bus or a wire in memory. Packets, sessions, channels, acknowledged and best-effort messages, calls with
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
| [`link/mqtt`](mqtt) | MQTT 5 through a broker (spec 4.7): `Connect` for a device, `Listen` for a host; the only package that imports an MQTT client (paho.golang) | built; `WithDialer` takes the application's own connection (TLS, WebSocket, proxy); no `Use` of a connected client (4.7 could not be kept true with it); no TLS or WebSocket test |
| [`link/codec/protobuf`](codec/protobuf) | The codec for `proto.Message`, codec id 1 | built |
| [`link/bluetooth`](bluetooth) | BLE central, the GATT profile of spec 4.6 | skeleton |
| [`link/can`](can) | The CAN binding (spec 4.8): `Connect`, `Use`, a frame port, UDP frames; SocketCAN and slcan ports as source | built over a simulated bus; SocketCAN and slcan not run |
| [`link/can/isotp`](can/isotp) | Link's own ISO-TP engine of the CAN binding: no goroutine, no clock, no port; the 385 cases of `can.linkvec` | built |
| [`link/can/sim`](can/sim) | A simulated CAN bus for tests: arbitration, bit counts, bus-off, overrun, loss | built |
| [`link/examples`](examples) | The starter: a host, a device and the generated code, a module of its own | built |

## Installation

```bash
go get github.com/the-protobuf-project/runtime-go/link
```

The module needs `google.golang.org/protobuf` (the codec) and `golang.org/x/sys` (termios for `serial`, SocketCAN for `can`). Nothing else.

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
| `can` | `Connect(ctx, "can0", cfg, can.WithIDs(0x120, 0x121))`, `Use(port, cfg, opts...)` | a frame port: a SocketCAN interface (Linux, not run), an slcan adapter (not run), UDP frames (a test), or your own; see [CAN](#can) | boundaries, ordered | CRC trailer, progress ACKs, fragment window |

`udp.Listen` is for a backend that devices send to: one port, one link for each device address, made at its first datagram.
A transport that requires a fact it lacks is refused by name (`transport.MissingError`): `udp.WithRequire(transport.Reliable)` fails.

## CAN

`can` is the binding of spec 4.8: one unit for each ISO-TP message, over classic CAN or CAN FD, with Link's own ISO-TP engine (the 385 cases
of `can.linkvec` pass, none skipped) over a frame port. The design is in `docs/design-can.md`.

```go
l, err := can.Connect(ctx, "can0", cfg, can.WithIDs(0x120, 0x121))                   // SocketCAN, Linux
l, err := can.Connect(ctx, "slcan:/dev/cu.usbmodem1101@115200", cfg, can.WithFixed(0x12, 0x34, 6, 6))
l, err := can.Use(port, cfg, can.WithFD(true), can.WithUnitSize(1000))             // a port of your own
```

- **The port.** `can.Port`: `Caps`, `State`, `Write(frame, tag)`, `Next`, `Notify`, `Abort`, `Recover`, `Close`. It never blocks and never calls
  Link; `Next` gives frames, "sent" confirmations (N_As needs them), state changes and overruns. A port serves one link.
- **Settings.** Identifiers (`WithIDs`, `WithExtended`, or `WithFixed` for the 29-bit form), `WithFD`, `WithTXDL`, `WithUnitSize` (24 to 65535, 244 by
  default; 4096 and above uses the escape of the first frame), `WithMaxPacket`, `WithBlockSize`, `WithSTmin`, `WithHandOver`, `WithRecovery`, `WithBitRate`
  (slcan), `WithStats` for the 12 counters of 4.8, `WithOnNote`. A setting out of its range is `ErrInvalidArgument`, and the facts are refused by name.
- **Down and up.** Bus-off is transport down; the session is lost; the binding asks the controller to recover after 1 s, doubling to 60 s,
  and the recovery is a new session. Error passive is counted and told, not down.
- **Ports.** `can.OpenUDP` (one CAN frame in each datagram on 127.0.0.1, for tests and for the interop peer), `can.OpenSocketCAN` (Linux),
  `can.OpenSlcan` (the Lawicel text protocol over `serial.OpenBytes`), and the simulated bus of `can/sim`.
- **Not run.** SocketCAN and slcan are source that has never opened a socket or spoken to an adapter: there is no Linux, no CAN interface and
  no adapter here, so each says "NOT RUN" in its doc comment. The SocketCAN port compiles for Linux (`GOOS=linux go vet ./can/...`); every
  statement about slcan is written from memory, and its tests talk to a fake adapter written from the same memory. Nothing was run on
  a real bus: bit timing, error counts and arbitration are those of the simulation.
- **What differs from the C build.** No router (one port, one link). The hand-over holds 4 units by default (`WithHandOver`, 1 to 64), where C holds 1: 4.8 gives 1 to a binding in which
  Link takes each unit by a call, and 4 to one that hands over by a queue, and the Go transport hands units over by a channel that Link reads on its own goroutine,
  so with traffic both ways at once H of 1 costs a repair for most units on a bus with no delay (the numbers are in `docs/design-can.md`).
  STmin also holds across a block boundary, from the last CF (4.8 asks it; the C build sends the first CF after a CTS at once and must change). Link's timers run on the real clock, so the tests of a link above the bus run in real time, and the engine tests run in virtual time.
  The slcan "sent" is the adapter's word that it took the frame, weaker than "on the bus"; `Abort` there drops nothing and bus-off is not seen.
  A write that the port refuses is answered as 4.8 says: queue full (WOULD_BLOCK) is offered again at
  every pass until N_As (N_Ar for an FC) runs out; bus-off or stopped (IO) ends the transfer and the state event of the port takes the transport down;
  a format the port lacks (UNSUPPORTED) ends it at once and counts CAN_N_AS (CAN_N_AR for an FC).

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
  session and the names; three readings; ConfigureReporting and the readings that follow; its edges, 50 ms and 61 s, both refused; a replay with a
  consumer slower than the device; counts of 61 and 0 refused; a replay cancelled; a replay past its deadline), each followed by a line that begins with
  `host: `, the same lines as the C host of runtime-cpp. `starter_host -case bounds ...` (over UDP or with `-mqtt`) runs the other case instead, `bounds`
  of the starter README: twelve steps at the limits of the contract and just outside them, `host: bounds N: ok` after each and `host: bounds passed` at the end.
- `starter/device`: a device on the generated role=device code; `go test ./starter` runs the host against it over a wire in memory. A value outside the contract
  (an interval below 100 ms or above 60 s, a count below 1 or above 60) is refused with INVALID_ARGUMENT and changes nothing; the limits are accepted. The device says
  `device: interval N ms` for each interval it accepts and `device: refused ConfigureReporting` or `device: refused ReplayReadings` for each refusal.

```bash
(cd examples && go build -o starter_host ./starter/cmd/starter_host)
starter_device 4000 4001 &                 # the C device or the C++ device of runtime-cpp
./starter_host 4001 4000                   # exit 0: every check held
```

runtime-cpp runs this host against its C device and its C++ device over UDP (`cpp:cross_go_c_test` and `cpp:cross_go_test`, the binary named
by `TPP_STARTER_GO_HOST`).

### The starter over MQTT

Every language can meet the others through a broker: the host and the device take the same three switches, and print the same lines.

Build (from the folder `link` of runtime-go; no network is needed when the module cache holds the modules):

```bash
(cd mqtt/internal/broker && GOWORK=off go build -o /tmp/broker .)          # the test broker of link/mqtt: loopback, no authentication, no TLS
(cd examples && GOWORK=off go build -o /tmp/starter_host ./starter/cmd/starter_host && GOWORK=off go build -o /tmp/starter_device ./starter/cmd/starter_device)
```

Run, each in its own terminal or in the background (the order of the last two does not matter; the HELLOs of both ends find each other
at once):

```bash
/tmp/broker -addr 127.0.0.1:1883                                            # prints: LISTENING 127.0.0.1:1883
/tmp/starter_device -mqtt tcp://127.0.0.1:1883 -prefix tpp/link -device thermo-001 [-seconds N]
/tmp/starter_host   -mqtt tcp://127.0.0.1:1883 -prefix tpp/link -device thermo-001
```

`-mqtt` is the broker URL, `-device` the device_id (1 to 64 bytes of `A-Z a-z 0-9 . _ -`, also the MQTT client identifier of the device)
and `-prefix` the first levels of the topics (default `tpp/link`, the same at both ends); the topics are `PREFIX/ID/from-device` and
`PREFIX/ID/to-device` (spec.md 4.7). The host lists its one device, so it subscribes to one topic and needs no wildcard. A host or a
device of any language that takes these switches and prints these lines runs in the same script; a harness may wait for:

| Program | Line (a line begins with it) | Meaning |
| --- | --- | --- |
| broker | `LISTENING 127.0.0.1:PORT` | the broker accepts connections; PORT is the real port when `-addr` had port 0 |
| device | `device: starter_device (Go, runtime-go), MQTT URL, prefix P, device ID` | first line; the name in brackets is the language |
| device | `device: table: 3 names, names digest 0xf96d1da9, schema digest 0x2dd3c53d` | the numbers of the table; the host prints the same after `host: ` |
| device | `device: listening` | connected to the broker and subscribed to its to-device topic: start the host now |
| device | `device: session open` | the host's HELLOs arrived and the session is open |
| device | `device: stopped` | after SIGINT, SIGTERM or `-seconds N`; exit code 0 |
| host | `host: starter_host (Go, runtime-go), MQTT URL, prefix P, device ID` | first line |
| host | `host: session open: names agreed 3, schemas equal true` | phase 0 done |
| host | `host: all 8 phases passed` | every check held; exit code 0 (with `-case bounds`: `host: bounds passed`) |
| host | `host: FAILED in phase N: ...` | a check failed; exit code 1 |

Exit codes: host 0 every check held, 1 a check failed, the link failed or the run took longer than 60 s, 2 usage; device 0 it ran and
stopped, 1 it could not start or another connection took its client identifier, 2 usage. A broker that is not there shows as a host
that fails in phase 0 after 10 s and a device that never prints `device: listening`. `go test ./starter` in `examples` builds the
broker and both programs and runs exactly these command lines (`TestStarterOverMQTT`, and `TestBoundsOverMQTT` with `-case bounds`).

**Which program another language runs against.** `starter_host` and `starter_device` above are the only Go programs that carry a workload over MQTT:
a C or Kotlin end of the starter (same switches, same lines) runs against the other Go program of the pair, with the broker above between them.
`cmd/linkpeer`, the Go peer of the interop harness of runtime-cpp (the long workload, byte-for-byte traces), has no MQTT mode (serial, UDP and
CAN over UDP only), so that workload has no Go peer over MQTT yet; a run of it over MQTT by another language needs a program of its own on the Go side.

## Configuration

`link.NewConfig(opts...)` takes the defaults of the spec: `WithMaxPacket`, `WithMaxMessage`, `WithChannels`, `WithSlots`,
`WithMaxCalls`, `WithFragWindow`, `WithStreamWindow`, `WithTimeouts`, `WithNames`, `WithCodecs`, `WithSubscribeBuffer`,
`WithDeadline`, `WithNonce`, `WithClock`, `WithSecurity`, `WithTrace`. Generated code sets the names, the digests and the sizes of its table. A configuration
that the core refuses is `ErrInvalidArgument`.

`FragWindow` is W of spec 6.1, the fragments that the peer may have outstanding; it is a setting and nothing derives it from the
facts of the transport, as in the C and Kotlin runtimes. On a transport that does not keep order a later fragment can arrive before
the first and is answered `BUSY` (spec 6.2); nine in a row end the message. Over the harsh bad wire of the soak the default of 8
measured 55 refusals in a run of 120 messages and a window of 1 none, and the soak of this module runs with 1 for that reason.

**Security.** `Config.Security` (`WithSecurity`) makes a link a required side of spec section 10 (pre-shared key, sealed packets); off by default. The application supplies the primitives (`core.Crypto`; `link/crypto` is a provider); a link never
falls back to plain packets (`docs/design-security.md`). **This is Link's own combination of published parts and needs an independent
review before a product relies on it** (spec section 10.8).

## Call tracing

A link can report what happens to each call and publish, with no change on the wire: `link.WithTrace(hook, mask)` gives the hook a small
typed value, `trace.Event`, for each moment (START, FIRST_OUT, RETX, ACKED, IN, HANDLER_BEGIN and END, REPLY_QUEUED, DONE, and the session
and packet events by mask). It holds numbers only, never a payload byte, a key or a topic text, and the codes are those of the Kotlin runtime.
Without a hook every site costs one nil check. The hook runs on the owner goroutine of the link; it must not block and must not call the
link (a call of the link from it answers `ErrBadState`), and a panic of it is contained and reported as `EventTraceFault`.

```go
rec := trace.NewRecorder(1000, func(r trace.Record) { // one record for each finished call or publish
	status, _ := r.Status()
	log.Printf("call %d: status %d, %d packets retransmitted", r.CallID, status, r.Retransmissions())
})
l, err := udp.Connect(ctx, addr, link.NewConfig(link.WithTrace(rec, trace.DefaultMask)))
// later, with the records of both ends (clocks are never compared across ends):
for _, j := range trace.Join(rec.Finished(), other.Finished()) { _ = j.Matched() }
```

`trace.Join` pairs the records of the two ends by (caller's nonce, call id). To send the same events to OpenTelemetry-style spans use the adapter
of the nested module `link/telemetry` (`linktelemetry.New(signals, "udp", names)` is a `trace.Tracer`): it starts a client span and a server span with
the time of the event, ties them with the attribute `link.call.key`, and never blocks the link, counting what it drops. The link module itself does not
import telemetry. The design is in `docs/tracing*.md` of the link repository.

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
- **CAN.** `go test ./can/...`: the 385 cases of `can.linkvec` against the engine; two links over the simulated bus (classic, extended, FD,
  a message of 4,500 bytes with the escape) run publish, call and the three stream shapes; frame loss, a lost flow control frame (N_Bs), overrun, bus-off and recovery,
  two links on one bus, refused settings; 2,000 acknowledged messages over a bus that loses 1 per cent of the frames; two links over UDP frames and over a fake slcan adapter;
  two Go interop peers carry a session over CAN frames (`linkpeer --can-udp`). The race detector is clean.
- **Tracing.** `go test ./core ./trace .`: the order and fields of the events of a unary call, an acknowledged and a best-effort publish, a stream, a cancel, a deadline, a retransmission and a lost session; a panicking hook; no allocation per event; the same packets with tracing on and off; and 1,000 calls over a lossy wire joined from the records of both ends (`TestRecordsOfBothEndsJoinOverALossyWire`). `cd telemetry && go test ./...` for the adapter.
- **The starter.** `cd examples && go test ./...`; the cross test above.
- `go vet`, `gofmt` and `golangci-lint` are clean.

## What is not built

- **Bluetooth** (`bluetooth`): a package with its types and `ErrNotImplemented`; it waits for a BLE library (not in the module cache).
- **CAN on hardware**: the SocketCAN port and the slcan port have never run; see [CAN](#can). No interop run with the C CAN binding: the two
  share the bytes of the UDP frame port, but the C side has not built it.
- **The call id**: a call is cancelled by its context, and its numeric id is not exposed, as the C API exposes it.

## Diagrams wanted

Not drawn here; each is a brand-kit SVG with its `.diagram.ts` in `docs/assets`: the layers (wire, core, link, transports); the owner
goroutine with its channels; the open path of a session; a call with its deadline and cancel mapped to `deadline_ms` and CANCEL; credit
and consume on a stream; the starter (host, device, generated code, payload module).
