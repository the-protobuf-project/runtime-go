# Link for Go: design

Status: built, except what is named here. Working and tested: `wire`; `core` (all 1,665 shared vectors pass, none is skipped; security is built,
`docs/design-security.md`, and needs an independent review before a product relies on it); `crypto` (the provider of section 10); the program layer (the root package); `codec/protobuf`; the transports `memory`, `udp` and `serial`; the interop peer
`cmd/linkpeer` (33 tests of the runtime-cpp harness with the C peer in both roles, all passing); and the starter in `examples`: the generated code of
both roles, a host (`starter_host`, run against the C and the C++ device of runtime-cpp over UDP) and a device. The CAN binding (`can`, `docs/design-can.md`) is built and tested over a simulated bus and UDP frames; its SocketCAN and slcan ports have never run. Not built: `bluetooth` (a skeleton
that returns `ErrNotImplemented`), and the numeric call id (a call is cancelled by its context). The sections below are the
design as it was written. The design is written from `spec.md` (sections 1 to 8 and 14), `vectors.md`,
`api.md`, `interop.md` and `generator.md` section 12 of the link repository, with the Kotlin runtime as the model for a managed language and
`runtime-go/streams` as the house style. Diagrams are not drawn in this document (list at the end).

This design is split into files of at most 200 lines each, the limit of the repository for hand-written files.

| File | Holds |
| --- | --- |
| `DESIGN.md` | (a) the package tree, (f) the order of work, (g) the open questions, the diagrams wanted |
| `docs/design-api.md` | (b) the exported API of the program-facing layer, errors, configuration |
| `docs/design-concurrency.md` | (c) who owns the core, waiting, cancel, session loss, Close |
| `docs/design-transports.md` | (d) the transport interface, each transport, the libraries and the module cache |
| `docs/design-tests.md` | (e) the vector runner, interop, race, fuzz, what stays for later |

## (a) The package tree

Module `github.com/the-protobuf-project/runtime-go/link`, in the folder `link`, listed in `go.work`. Names follow `streams`: a
root package with the contract and `doc.go`, `core`, `codec/protobuf`, `internal`, one folder for each provider, `examples` as a
module of its own later. Every package has a `doc.go` (the docs generator checks it). The skeleton has no third-party import.

| Package (import path after `.../link`) | What it is | Imports |
| --- | --- | --- |
| `link` (root) | The contract type `Link`, the descriptors `Topic` and `Method`, typed `Publish`, `Subscribe`, `Call`, `Serve` and the stream calls, `Codec`, `Config`, errors, events; the owner goroutine; `Start` | `core`, `transport`, std |
| `core` | The state machine of spec sections 3 to 8 and 14: no goroutine, no clock, no I/O; driven by `Receive`, `Tick`, `PollSend` with explicit time | `wire`, std |
| `wire` | Pure byte functions: CRC trailer, COBS, stream splitter, varints, packets, message headers, drop reasons | std |
| `transport` | The `Transport` interface, `Facts`, `Event`, `Bits`, `Check` for required facts | `core` (for `Facts`), std |
| `memory` | Two ends of a wire in one process, with a seeded bad link (test pair of spec 4.5) | `link`, `transport` |
| `udp` | UDP datagrams: `Connect`, `Use`, and `Listen` for a backend that devices send to | `link`, `transport`, `net` |
| `serial` | A tty on macOS and Linux: termios, COBS frame, CRC | `link`, `transport`, `golang.org/x/sys/unix` |
| `can` | SocketCAN on Linux, SLCAN over serial on macOS (later) | `link`, `transport`, `serial`, `golang.org/x/sys/unix` |
| `bluetooth` | BLE central, GATT profile of spec 4.6 (later) | `link`, `transport`, a BLE stack library (not in the cache) |
| `codec/protobuf` | `link.Codec` for `proto.Message`, codec id 1 | `link`, `google.golang.org/protobuf` |
| `internal/vec` | Parser and runner of the `.linkvec` files; used by tests and by the peer | `core`, `wire` |
| `internal/peer` | The interop peer of `interop.md`: lockstep over a core, real time over a link | `core`, `link`, `udp` |
| `cmd/linkpeer` | `main` of the peer; built by the harnesses of the C and Kotlin repositories | `internal/peer` |
| `examples` | The starter service: generated code of both roles, a host (`starter_host`) and a device, the payload module `_gen`; a module of its own as `streams/examples` | `link`, `udp`, `memory` |

Rules of the tree:

1. Imports go one way: `wire` <- `core` <- `transport` <- `link` <- the transports <- `internal/peer` <- `cmd`. `core` never imports `link`.
2. `core` and `wire` have no goroutine, no `time.Now`, no `net`, no cgo and no third-party import. They are the part that the
   vectors drive exactly as the Kotlin and the C cores are driven.
3. A transport package imports `link` for `Config`, `Link` and `Start`, and nothing of another transport but `serial` (for `can`).
   A program that imports `serial` links neither Bluetooth nor CAN.
4. `streams/topic` (typed views for generated code) has its twin in the root: `Topic`, `Method` and the generic functions. The Go
   target of the generator comes later and writes a service object over them (see the fit in `docs/design-api.md`).
5. Hand-written files stay at or under 200 lines; every exported name has a doc comment; `gofmt`, `go vet` and the lint of
   `.golangci.yml` are the gate.

## (f) The order of work: four packages, disjoint files

The interfaces between them are the signatures in the skeleton, in the files named in the column "Fixed by". A change of one needs
the reviewer's word and a line under "Changes of fixed interfaces" at the end of this file. Workers build with `GOPROXY=off go build ./...` in `link`. In workspace mode that command, and `-mod=readonly`, may ask for
`github.com/arangodb/go-driver/v2@v2.5.0`, which another module of the workspace needs and the module cache lacks; then use
`GOWORK=off`. Go also rewrites `go.work.sum` in workspace mode: do not commit that file.

| Work package | Files (only these) | Fixed by | Needs from the others |
| --- | --- | --- | --- |
| A. Wire and tools | `wire/*`, `internal/vec/*`, `internal/peer/*`, `cmd/linkpeer/*`, `testdata/vectors/*` | `wire` signatures; the public API of `core` | the engine, only to run the vectors |
| B. Engine | `core/*.go`: session, HELLO, control, rx and tx pipelines, timers, channels, slots, calls, streams, counters | `core/*.go` signatures; `wire` signatures | `wire` bodies (CRC, COBS, packets) |
| C. Program layer | `*.go` of the root, `codec/protobuf/*` | `link` root signatures; `core` API; `transport` API | a fake endpoint until B lands |
| D. Transports | `transport/*`, `memory/*`, `udp/*`, `serial/*`; later `can/*`, `bluetooth/*` | `transport` API; `link.Start` | `link.Start` (stub until C lands) |

Work inside a package is free: B is the critical path (about the size of the Kotlin core, 70 small files). B can be split in two
once HELLO and SETUP work: B1 session, control, timers, rx and tx pipelines (vectors `handshake`, `setup`, `session`, `stream`, `crc_binding`);
B2 channels, slots, fragments, ACKs, BUSY, calls, streams (`sequence`, `fragments`, `reliability`, `scheduler`, `calls`, `streaming`). Their meeting
point is inside `core`, so the two agree on it in a note before they start.

Milestones, each with an exit that a command shows:

1. M1 (A, B): `wire` passes the function cases of `frame.linkvec` and the fuzz targets run 60 s clean; the runner parses all 16 files.
2. M2 (B): a link reaches OPEN against a scripted peer: `handshake`, `setup`, `examples` pass.
3. M3 (B): every vector passes (the runner prints the counts per file; security cases ran after link#19, before it they were skipped by name).
4. M4 (C, D): two links over `memory` run 10,000 messages over a bad wire with the race detector on; `udp` and `serial` (a pty pair) pass the same test.
5. M5 (A): `linkpeer` passes the lockstep interop against the C peer, both ways, then the real-time profile over UDP.

## (g) Open questions for the reviewer, each with a recommendation

| # | Question | Recommendation |
| --- | --- | --- |
| 1 | One module or nested modules? A serial program that imports a module with a Bluetooth library lists it in `go.mod` | One module for `core`, `memory`, `udp`, `serial`, `can`, `codec/protobuf` (house style: `streams` has every broker in one). `bluetooth` becomes a nested module with the same import path when its library is chosen; callers change nothing |
| 2 | Where do the vectors come from in CI? They live in the link repository, not in runtime-go | Copy the 16 files (2.3 MB) into `testdata/vectors` with a checksum list and a sync script; the test fails on a missing or changed file |
| 3 | The brief says every shared vector passes, and security is for later: the two security files hold 198 of the 1665 cases, and 189 of those need `security=required` | Run every case that does not need `security=required`; skip the others by name and count them; the report shows 1665 = passed + skipped. Closed by link#19: security is built and no case is skipped |
| 4 | `Use` returns `(Link, error)`; `streams` `Use` returns the contract only | Keep the error: Use refuses a socket that is not connected, a bad unit size and a required fact the transport lacks, by name |
| 5 | One owner goroutine per link, or a mutex around the core? | Owner goroutine, as the C and Kotlin runtimes (one owner per link); no user code runs under a lock, and the interop peer needs one order of events |
| 6 | Payload slices handed to `Listener` are valid until the callback returns (C style) or copies (Kotlin style)? | Valid until return in `core`, copied once in the link layer, so the core allocates nothing per message |
| 7 | `udp.Listen` (one link per device address) in v1? | Yes: a backend that devices send to needs it, and `Connect` alone cannot serve it |
| 8 | CAN is a "later" binding in spec 4.5 with no identifiers, no ISO-TP rule and no macOS adapter | Write spec 4.7 first (FD direct, 64-byte unit, two identifiers; classic through ISO-TP), then `can`; macOS speaks SLCAN over `serial` |
| 9 | Bluetooth library (not in the cache) | `tinygo.org/x/bluetooth` behind the small `bluetooth.Client` interface; cgo only in that package on macOS; confirm version, licence, size before work starts |
| 10 | Real-time interop needs `--bad PROFILE`, whose generator is in the C soak and not in `interop.md` | Lockstep first (the orchestrator spoils units); run real time with `--profile none`; port the profiles from `runtime-cpp link/tests/soak` later |
| 11 | Register `link` in `dependabot.yml`, `release-please-config.json` and the manifest? The brief names only `go.work`, the CI matrix and the docs input | Do it in the pull request that carries the first implementation; `dependabot.yml` says its list must track `go.work`. The CI matrix is read from `go.work`: nothing to add |
| 12 | The stream window default is 4 in Kotlin and 0 in C | 4, with `link.NoStreaming` to turn it off; the zero `Config` then streams, as the Kotlin default does |

## Diagrams wanted (not drawn here)

Each is a brand-kit SVG with its `.diagram.ts`, in `link/docs/assets`, drawn through the diagram maker when the README is written:
the layers (wire, core, link, transports); the owner goroutine with its channels; the open path of a session (reuse the spec's session
diagram where it fits); a call with its deadline and cancel mapped to `deadline_ms` and CANCEL; credit and consume on a stream.

## Changes of fixed interfaces

No signature of the skeleton changed. Added in `core` (names only, for the layers above): the constants `StatusOK` to
`StatusUnauthenticated` of the type `core.Status` (`core/status.go`), so that `link` need not repeat the numbers of spec.md 7.5.
`core.New` also refuses a nil nonce source and a nil listener with `ErrInvalidArgument`, and reads 0 as the default for
`MaxPacket`, `Channels` and `MaxMessage`, as the field comments say.

Security (spec section 10, `docs/design-security.md`): `core.Config` gains `Security *Security` (nil is an off side, as before), `core.New` can refuse a configuration that cannot protect, `core` gains the interface `Crypto`, the events `EventSecurityRefused` and `EventSecurityDiffers`, the cause `LostSecurity`, four counters (`NumCounters` is 39) and the status AUTH; nothing else of `core` changes its signature. A new package `crypto` holds the provider.
