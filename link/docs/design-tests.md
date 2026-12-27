# Link for Go: test plan (e)

## Vector runner

`internal/vec` parses the format "linkvec 1" of `vectors.md` and runs each case against a `core.Core` with a recording listener and a
fake clock. It runs **all 16 files** (1665 cases; `bad_input` 283, `streaming` 359, `security` 196, `calls` 133, `session` 125, `reliability` 110,
`handshake` 96, `fragments` 71, `setup` 53, `sequence` 49, `frame` 47, `examples` 41, `stream` 41, `crc_binding` 39, `scheduler` 20,
`security_streaming` 2). Parts: the parser (link lines, macros, steps, checks, function cases `crc`, `cobs_encode`, `cobs_decode`), the case
builder (every link key, zero meaning default; MALFORMED handler result maps to INVALID_ARGUMENT), the step runner (`now`, `up`, `down`,
`set_mtu`, `rx`, `tx`, `publish`, `call`, `cancel`, `reply`, `ping`, `close`, `clock`, `nonce`, `on_message`, `on_request`, `item`, `end`, `ritem`, `consume`,
`on_item`, `ephemeral`, `send_counter`) and the checks (`got message/request/result/event/item/ritem`, `state`, `count`, `deadline`).

The test is `go test ./internal/vec`, one subtest for each case, named `file/case`. The vectors are read from `testdata/vectors`
(open question 2) or from the directory in `LINK_VECTORS`. The output ends with one line per file: cases, passed, skipped (security that is
not built, named), failed. "Every shared vector passes" means failed = 0 and the skipped cases are those that need `security=required`
(189 of the 198 cases of the two security files at the time of writing); they are skipped, never edited out.

## Interop

`cmd/linkpeer` speaks "linkpeer 1" of `interop.md`. Lockstep profile first (stdin commands, EVENT lines, `rc N`, `ok`, the nonce series
`splitmix64(SEED xor (ROLE_INDEX<<40) xor k)`); then real time, `linkpeer --udp LOCAL_PORT PEER_PORT [--bad PROFILE]`, which exits 2 for an
unknown argument so the orchestrator can fall back to `--profile none`. The harnesses of the C and Kotlin repositories run it as they run
their own peers; for the pairs that include C the target is 10,000 messages over the bad link, each seed, both roles.

```
go build -o /tmp/linkpeer ./cmd/linkpeer
bazel run //link/tests/interop:interop -- --a /tmp/linkpeer --b <C peer> --seeds 3 --messages 10000 --profile bad --mtu 244 --restarts 1
bazel run //link/tests/interop:interop -- --a /tmp/linkpeer --b <C peer> --seeds 3 --messages 10000 --udp --profile none
```

The orchestrator is in `runtime-cpp` (`link/tests/interop`); this task runs neither Bazel nor the C build. Pairs: Go with C, Go with Go, Go
with Kotlin, and Go with C++ where its harness has a peer (both ways each).

## Unit and integration tests

| Level | What | Where |
| --- | --- | --- |
| wire | table tests of CRC (check value `CBF43926`), COBS round trips, splitter on split input, varints, packets, headers | `wire` |
| core | scripted tests that are not vectors: counters add up, `NextDeadline` is exact, no allocation in `Receive` of a DATA (`testing.AllocsPerRun`) | `core` |
| link | two links over `memory`: publish, subscribe, call, deadline, cancel, serve, 3 stream shapes, session loss, `Close` in every state | root |
| bad link | 10,000 messages, acknowledged and best-effort, over `memory` with drop/repeat/reorder/delay/corrupt from a seed; compares delivered with the rules of spec 5 | root, `memory` |
| transports | `udp` on loopback, `serial` on a pty pair, `can` on `vcan0` (Linux CI only, skipped when absent) | each package |
| codec | `codec/protobuf` round trip with a generated message; a wrong type is `ErrInvalidArgument` | `codec/protobuf` |

## Race detector and leaks

`go test -race ./...` is the CI command of the module (the runtime-go CI already runs `-race`). Every root and transport test ends with
`goleak.VerifyNone(t)`. A stress test runs 50 links closing at random moments.

## Fuzzing

Go native fuzzing (`go test -fuzz`) of: `wire.Parse` (never panics, round trip when it accepts), `wire.DecodeCOBS`, `wire.Splitter.Feed` with split
input equal to whole input, `wire.CheckTrailer`, `core.Receive` on arbitrary units after a valid HELLO (never panics, never exceeds the
configured memory, counters stay consistent). The corpus is seeded from the `bad_input` and `frame` vectors. CI runs each target 30 s on
a pull request; a longer run is a nightly job.

## Lint and build gates

`gofmt -l` empty, `go vet`, `golangci-lint` with the repository's `.golangci.yml`, `CGO_ENABLED=0 go build ./...`, a check that every
package has a `doc.go`, and the docs generator (`make docs-check`).

## What stays for later

| Item | Why |
| --- | --- |
| Bluetooth central | library not on disk (open question 9); needs the board and the Pixel for the real test |
| CAN | spec has no CAN section yet (open question 8); `vcan0` test needs Linux with the kernel module |
| Security (SEALED, Noise, the 4 extra counters, 3 extra drop reasons) | optional in v1 of the spec, off by default; the core keeps room (packet type, counters, event codes) and the 189 cases are counted as skipped |
| Soak (hours, real time, bad link) | after M5 |
| Hardware | none in this task; the board test is a separate step |
| Examples module and README with diagrams | after the API settles; diagrams through the diagram maker |
