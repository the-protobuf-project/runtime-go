# Link for Go: transports and libraries (d)

## The transport interface

A transport moves wire units and states facts; it knows nothing of Link's packets. It is in package `transport`:

```go
type Facts = core.Facts      // Boundaries, Integrity, Ordered, Reliable bits, MaxUnit, and the wire unit size the core derives
type Transport interface {
    Facts() Facts
    Events() <-chan Event    // Up, UnitSize(n), Received(unit), Down(err); closed after Down or Close
    Send(ctx context.Context, unit []byte) error  // one unit; returns when the stack took it; honours ctx
    Close() error            // releases what the transport opened; idempotent
}
```

Rules: `Events` delivers units in order and never blocks the stack's reader for long (the link reader forwards at once); a unit given
to `Send` may be reused when `Send` returns; `Send` after `Close` returns an error and never panics; `Close` unblocks a `Send` in progress.
`transport.Check(facts, require)` refuses by name what the caller required and the transport lacks, as a `MissingError` that wraps
`ErrUnsupported` (spec 4.1: required facts are never downgraded). The core adds, by the facts: COBS frame and CRC trailer (no
boundaries), CRC (no integrity), progress ACKs and the fragment window (not reliable).

## Per transport

| Package | Route | Library | In the module cache | Notes |
| --- | --- | --- | --- | --- |
| `memory` | channels in one process, seeded impairment | std | yes | first; the test pair; facts configurable |
| `udp` | `net.UDPConn` | std | yes | first; boundaries, not integrity-safe (CRC), not reliable; unit 24..1400; `Listen` for many devices |
| `mqtt` | paho.golang (`paho`, not autopaho) | `github.com/eclipse/paho.golang` | yes | boundaries, integrity, ordered, not reliable; unit 20..65535 cut to the broker's limit; `Listen` for many devices; the only package that imports a client |
| `serial` | `os.File` + termios, non-blocking, `poll` through the runtime | `golang.org/x/sys` v0.50.0 | yes (11 MB, extracted) | first; stream, ordered; COBS + CRC; macOS `IOSSIOSPEED` for non-standard speeds; a pty pair for tests |
| `can` Linux | SocketCAN: `unix.Socket(AF_CAN, SOCK_RAW|SOCK_DGRAM, CAN_RAW|CAN_ISOTP)`, `unix.SockaddrCAN` | `golang.org/x/sys` v0.50.0 | yes (the constants and the sockaddr are in it) | needs spec 4.7 (open question 8); virtual `vcan0` for tests |
| `can` macOS | an SLCAN adapter over `serial` (ASCII frames `T...` / `t...`) | `golang.org/x/sys` through `serial` | yes | no kernel CAN on macOS; the adapter is a serial device |
| `bluetooth` | central role; GATT profile of spec 4.6 | **see below** | **no** | later; its stack library is the only third-party code of the module |

## Libraries, by what is on this machine

`GOPROXY=off`; the cache is `$(go env GOMODCACHE)`. "Verified" means seen on disk; every other fact below is from memory of the
projects and was **not checked** (no network was used), and must be confirmed before use.

| Library | Needed by | State | Facts |
| --- | --- | --- | --- |
| `golang.org/x/sys` | serial, can | on disk, extracted, v0.50.0, 11 MB (verified); the `streams` module already requires it | BSD-3-Clause |
| `google.golang.org/protobuf` | `codec/protobuf` | on disk, extracted, v1.36.12, 15 MB (verified); other modules require it | BSD-3-Clause |
| `go.uber.org/goleak` | leak tests | on disk, extracted, v1.3.0 (verified) | MIT |
| `go.bug.st/serial` | not needed: `serial` is written over `x/sys` | **not on disk** | latest unknown; BSD-3-Clause (unverified); about 0.5 MB of source (unverified) |
| `tinygo.org/x/bluetooth` | `bluetooth` central | **not on disk** | version unknown; BSD-3-Clause (unverified); about 1 MB; on macOS it pulls `github.com/tinygo-org/cbgo` (cgo, CoreBluetooth), on Linux `github.com/godbus/dbus/v5` (MIT) |
| `github.com/godbus/dbus/v5` | BlueZ by hand, or through the above | only `go.mod` files of v5.0.3, v5.0.4, v5.0.6 on disk, no source | MIT (unverified); 0.5 MB (unverified) |
| `go.einride.tech/can` | alternative for `can` | **not on disk** | MIT (unverified); not needed: `x/sys` has the socket |
| `github.com/creack/pty` | a pty in the serial test | **not on disk** | MIT; not needed: `unix.Openpt`-style calls in `x/sys` (`unix.IoctlGetInt TIOCGPTN`) or `os/exec` with `script` |

**What stops.** Only Bluetooth needs a library that is not on this machine. Per the brief, that item stops here: no code that imports it is
in the skeleton, `bluetooth` has the profile constants, the `Client` interface and stub functions, and the choice waits for the reviewer
(open question 9) with name, version, licence and size confirmed first. The other transports have no stop. The choice between
`tinygo.org/x/bluetooth` and an own thin binding of CoreBluetooth (cgo, Objective-C) and BlueZ (D-Bus) is for the reviewer: the first is
maintained and has one API for both, but its macOS path is cgo; an own binding costs a month and keeps the core free of it. The
`bluetooth.Client` interface makes the choice reversible, and lets the Bluetooth code of Link (the part that is ours) be tested with a fake.

## No cgo in the core

`core`, `wire`, the root, `memory`, `udp`, `serial` and `can` build with `CGO_ENABLED=0` (checked in CI by a build step). Only a
Bluetooth library may need cgo on macOS, and only the program that imports `bluetooth` pays for it.

## Facts for Go on each platform

macOS and Linux only (build tags `darwin || linux` in `serial`; a `tty_other.go` returns `ErrNotImplemented` elsewhere so `go vet` of
other platforms still compiles). Windows is not a target of this runtime.
