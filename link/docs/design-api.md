# Link for Go: the program-facing API (b)

The root package `link` is what a program imports. It is the contract (`Link`), the descriptors, the typed functions over it, the
codecs, the configuration, the errors and the events. The text below is the exported surface of the skeleton in short; the
signatures are in the files named in the first column and are fixed for work package C (see `DESIGN.md`, (f)).

| File | Holds |
| --- | --- |
| `link.go` | `Link`, `Topic`, `Method`, `Message`, `Info`, `State` |
| `start.go` | `Start`, `Ownership` |
| `topic.go` | `Publish[T]`, `Subscribe[T]`, `Call[Q,R]`, `Serve[Q,R]`, `Handler`, `Request` |
| `stream.go`, `serve.go` | the three stream shapes, caller side and served side; `Stream`, `Served`, `StreamHandler` |
| `codec.go` | `Codec`, `Payload`, ids, `Raw`, `JSON` |
| `config.go` | `Config`, `Option`, `NewConfig`, `With...` |
| `errors.go`, `events.go` | sentinels, `StatusError`, `Code`, `Event`, `Counters` |

## Connect owns, Use borrows

Both are in the transport packages, so a program imports only what it uses. Both return the contract type, as in `streams`.

```go
func Connect(ctx context.Context, target string, cfg link.Config, opts ...Option) (link.Link, error) // owns what it opens
func Use(borrowed X, cfg link.Config, opts ...Option) (link.Link, error)                              // never closes X
```

`Connect` takes a `ctx` that covers dialing only (open the device, bind the socket); the link lives until `Close`. It returns when
the transport is up, not when the session is OPEN: `WaitOpen` waits for that. Both end in `link.Start(tr, cfg, Owned|Borrowed)`,
the one place that builds the owner goroutine. A program with a transport of its own calls `Start` too. `Use` returns an error
where `streams` does not: it refuses a socket that is not connected, a bad unit size and a required fact the transport lacks
(open question 4).

## The contract type

```go
type Link interface {
    Publish(ctx context.Context, t Topic, payload []byte) error
    Subscribe(ctx context.Context, t Topic) (<-chan Message, error)
    Call(ctx context.Context, m Method, req []byte) ([]byte, error)
    Serve(m Method, h Handler) (stop func(), err error)
    OpenStream(ctx context.Context, m Method, req []byte) (*Stream, error)
    ServeStream(m Method, h StreamHandler) (stop func(), err error)
    State() State                      // Closed, Hello, Established, Open
    WaitOpen(ctx context.Context) error
    Events() <-chan Event              // session opened or lost (with its cause), peer info, drops; drops the oldest when full
    Info() Info                        // the peer's HELLO: version, channels, fragment window, stream window, names
    Counters() Counters                // a snapshot of the 35 counters
    Close() error                      // idempotent; waits for every goroutine of the link
}
```

The untyped methods carry bytes already encoded by the caller's codec; the typed functions below encode and decode and are what
generated code uses. `Subscribe` returns a channel closed when `ctx` ends or the link closes, as `streams` does. Each call gets a channel of its own and every
subscriber of a topic gets every message (the Kotlin layer does the same; the C and C++ layers keep one handler for each topic and a later
one replaces the first). An acknowledged message goes to all subscribers or to none: a subscriber that has no room answers BUSY for
everybody, the publisher sends it again, so the slowest subscriber delays it for all and none loses it or gets it twice. A best-effort
message is lost only by the subscriber that is full.

## Typed functions

```go
func Publish[T any](ctx context.Context, l Link, t Topic, v T) error
func Subscribe[T any](ctx context.Context, l Link, t Topic) (<-chan T, error)
func Call[Q, R any](ctx context.Context, l Link, m Method, q Q) (R, error)
func Serve[Q, R any](l Link, m Method, h func(ctx context.Context, q Q) (R, error)) (stop func(), err error)
```

`Topic{ID, Channel, Acknowledged}` and `Method{ID, Channel, Deadline}` are plain values; the ids are the 32..12287 range of spec
section 6, or the ids that the names table (section 8) assigned. An acknowledged publish returns `nil` only when the peer
acknowledged it (at most once, exactly once if it returns nil, spec 5.4); a best-effort publish returns when the packet was taken.

## Call: context becomes deadline and cancel

| Context | On the wire | Result |
| --- | --- | --- |
| `ctx` has a deadline | `deadline_ms` of the REQUEST, the time left, rounded up, clamped to 1..2097151; a longer deadline is sent as "none" and held locally | after the deadline: `StatusError` with DEADLINE_EXCEEDED, and `errors.Is(err, context.DeadlineExceeded)` |
| `ctx` has none | `Method.Deadline`, else `Config.Deadline` (default 30 s) | as above; `core.NoDeadline` leaves it open |
| `ctx` is cancelled | one CANCEL for the call id, then the call is forgotten | `ctx.Err()`, `errors.Is(err, context.Canceled)` |
| session lost | none | `StatusError` UNAVAILABLE |
| the peer answered with a status | none | `*StatusError{Code, Detail}` for a non-zero status |

A handler gets the REQUEST's remaining deadline in `Request.Deadline` and a `ctx` that is cancelled on CANCEL, on expiry and on
loss. A handler that returns `*StatusError` sends that status and its detail bytes; any other error is INTERNAL without text (the
text of a Go error does not leave the process).

## Streams: three shapes, credit as back-pressure

```go
func CallServerStream[Q, R any](ctx, l, m, q Q) (*ServerStream[R], error)       // Recv, All() iter.Seq2[R, error], Close
func OpenClientStream[Q, R any](ctx, l, m) (*ClientStream[Q, R], error)         // Send, CloseAndRecv, Close
func OpenBidiStream[Q, R any](ctx, l, m) (*BidiStream[Q, R], error)             // Send, CloseSend, Recv, All, Close
func ServeServerStream[Q, R any](l, m, func(ctx, q Q, out *Sender[R]) error) (stop func(), err error)
func ServeClientStream[Q, R any](l, m, func(ctx, in *Receiver[Q]) (R, error)) (stop func(), err error)
func ServeBidiStream[Q, R any](l, m, func(ctx, in *Receiver[Q], out *Sender[R]) error) (stop func(), err error)
```

`Recv` returns `io.EOF` after a status OK END and a `*StatusError` for any other status, after the items that arrived before the END; a call that the caller ended (its context, `Close`) returns its error at once and the items not yet taken are dropped. Credit is the window of spec 7.7: `Send`
waits while the peer has no room; `Recv` calls `consume` after it returned the item, so a reader that stops reading stops the writer;
nothing is buffered beyond the window `W` on either side. `Config.StreamWindow` is `W` (1..15; default 4; `NoStreaming` is 0 and a
stream call then fails with `ErrUnsupported`). `All` is the iterator form, with the error as the last pair. The fit with the
generator (generator.md section 12): a service object holds a `Link` and the three `Serve...` functions, and a client holds a `Link`
and the three `Call...` functions; no other API is needed.

## Codecs

```go
type Codec interface { ID() uint8; Marshal(v any) ([]byte, error); Unmarshal(data []byte, dest any) error }
```

Codec ids are spec 9.1 (0 raw, 1 protobuf, 2 flatbuffers, 3 capnp, 4 cbor, 5 json). `Config.Codecs` lists what this side has; SETUP
negotiates one id for each direction, and the typed functions use the id the peer announced. `Raw` and `JSON` are in the root;
`codec/protobuf` has id 1. A codec the peer lacks is `ErrNoCodec`. A payload that does not decode is dropped and counted, never
delivered as a zero value.

## Configuration

`NewConfig(opts ...Option) Config`; the zero `Config` is valid and means the defaults. The fields and their defaults are in
`config.go`; the ones the brief names: `FragWindow` (W of spec 6.1; default 8), `StreamWindow` (above),
`MaxPacket`, `Channels`, `MaxMessage`, `RxSlots`, `TxSlots`, `MaxCalls`, `AckTimeout`, `Retries`, `Reassembly`, `SetupTimeout`, `Deadline`,
`Names`, `SchemaDigest`, `Codecs`, `SubscribeBuffer` (16), `Nonce` (a `core.NonceSource`; default crypto/rand), `Clock`. `Validate` refuses a
configuration by name before `Start` builds anything.

## Errors

`ErrWouldBlock`, `ErrInvalidArgument`, `ErrBadState`, `ErrNotOpen`, `ErrUnknownID`, `ErrTooLarge`, `ErrNoCodec`, `ErrNotFound`, `ErrBusy`,
`ErrNoHandler`, `ErrUnsupported` are the results of the C contract with its numbers (`core.Code(err)`), re-exported from `core`; `ErrClosed` is
the link's own. `StatusError{Code, Detail, Op}` carries a `google.rpc.Code`; `errors.Is` matches `ErrUnavailable`,
`ErrResourceExhausted`, `ErrFailedPrecondition`, `ErrUnimplemented`, `context.DeadlineExceeded` and `context.Canceled`. `transport.MissingError`
unwraps to `ErrUnsupported`. Errors are values, never panics.

## Events and counters

`Events()` yields `Event{Kind, Cause, Code, Info}` for: transport up and down, HELLO exchanged, SETUP done, session OPEN, session lost with
one of the 8 causes, a packet dropped with its reason, a call expired. The channel has a queue of 64 and drops the oldest when
full, counting the loss, so a program that does not read it does not stall the link. `Counters()` is the 35 counters of the spec,
in the order of the interop `counters` line.
