# Test vectors and other tests

`go test ./internal/vec` runs the `.linkvec` files of this folder against the core; the format is in [`docs/vectors.md`](https://github.com/the-protobuf-project/link/blob/main/docs/vectors.md). `go test -short ./...` runs the rest of the packages without the long tests.

| Test | Command | What it does |
| --- | --- | --- |
| Soak | `go test ./` (without `-short`; takes about a minute) | Sends 10,000 messages (acknowledged publishes, calls, stream items) both ways over a bad wire in memory: 10 per cent each of drop, repeat, reorder, delay and corruption. Each must arrive once and in order |
| Starter | `cd examples && go test ./...` | Runs the host and the device of the starter, also over MQTT |
| Tracing | `go test ./core ./trace .` | The order of the events of a call, a publish, a stream, a cancel and a retransmission, and 1,000 calls over a lossy wire joined from the records of both ends |
| Interop | `TPP_INTEROP_GO` in runtime-cpp | Runs [`cmd/linkpeer`](../../cmd/linkpeer) against the C peer in both roles |

## Fragment window on a wire without order

A transport that does not keep order can deliver a later fragment first. The peer answers `BUSY`, and nine in a row end the message with `RESOURCE_EXHAUSTED`. The window (W of spec 6.1) is a setting and nothing derives it from the transport. With the default window one run in thirty of the soak lost a call or a stream to it (the comment of `fragwindow_test.go`), so the soak runs with a window of 1. Set it with `link.WithFragWindow`.
