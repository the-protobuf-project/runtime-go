# Link for Go: concurrency (c)

The core is a state machine with no goroutine; the root package gives it its goroutines. The model is the Kotlin runtime's, in Go
terms: one owner, commands in, units out, wakeups from the core's own deadline.

## Who owns the core

One **owner goroutine per link** (the "pump") is the only code that calls the core. Everything else sends it a command on an
unbuffered-or-small channel and, when it needs an answer, waits on a one-slot reply channel in the command. No mutex guards the core.
No user code (handler, subscriber, event reader) ever runs on the owner: the core's `Listener` callbacks only copy the payload once
and put it on a channel or start a goroutine. This is the C rule (one thread calls the core) and keeps the order of events a single
total order, which the vectors and the interop peer rely on.

| Goroutine | Count | Does |
| --- | --- | --- |
| owner (pump) | 1 | `select` over: commands, units from the reader, a timer at `core.NextDeadline`, the writer's "idle" signal, `ctx`/close. Calls `Receive`, `Tick`, `PollSend` and the app calls, with `now` from `Config.Clock` |
| reader | 1 | ranges over `transport.Events()`, forwards `Received`, `UnitSize`, `Up`, `Down` to the owner in order |
| writer | 1 | holds at most one unit taken from the core; calls `Transport.Send(ctx, unit)`; signals idle |
| handler | 1 per running call or stream | runs the user's `Handler`; ends with the call |
| per-subscription | 0 | none: a subscription is a bounded channel the owner writes with a non-blocking send |

The owner polls the core for a unit (`PollSend`) only when the writer is idle, so the core's retransmit and ACK timers run against
the real moment a unit leaves, and a slow transport slows the core instead of growing a queue. The core's `WireUnitSize` is read
after `SetMTU` and before each poll.

## How a blocked send waits

A send command (publish, call, item, reply) goes to the owner, which calls the core. Three outcomes:

1. Accepted: the owner answers the command and the caller returns (acknowledged publish: when the ACK arrives, see below).
2. `ErrWouldBlock` (the channel has its one acknowledged message in flight, or no credit): the command joins the FIFO **lane** of that
   channel inside the owner, and the core's counter WOULD_BLOCK counts it. The caller is blocked on the reply channel and on `ctx`.
3. A hard error (`ErrNotOpen`, `ErrTooLarge`, `ErrNoCodec`...): answered at once.

The core reports "this channel can send again" with its CAN_SEND flag (spec 5.5), which arrives as a state change after `Receive` or
`Tick`. The owner then retries the **head** of the lane of that channel only, in order. Lanes are per channel so that a reply may pass
a waiting call on another channel (the Kotlin rule), and FIFO inside a channel so that two publishes keep their order. For an
acknowledged message the caller returns when the core completes it: the `OnResult` of its call id or ACK. A best-effort message
returns when accepted.

## How context cancel reaches the core

| Where the caller is | What the owner does on `ctx.Done()` |
| --- | --- |
| waiting in a lane | removes the command; the caller gets `ctx.Err()`; the core never saw it |
| call in flight, REQUEST sent | `core.Cancel(callID)`: sends CANCEL (once, spec 7.3), frees the call entry; the caller gets `ctx.Err()`; a late REPLY is dropped and counted |
| call in flight, REQUEST not yet acknowledged | the same: CANCEL is queued behind the REQUEST, since the peer may have it |
| acknowledged publish in flight | the caller returns `ctx.Err()`; the message may still arrive (at most once is kept) |
| stream | CANCEL as for a call; the items in flight are dropped; `Recv` and `Send` return `ctx.Err()` |
| handler running | the owner cancels the handler's `ctx` when the core reports CALL_CANCELLED, CALL_EXPIRED or a session loss |

The deadline needs no goroutine of its own: the core tracks `deadline_ms` and reports the call expired; the `context.WithTimeout` of
the caller is a second guard and both end in the same result (the call is complete once; the second to arrive is ignored).

## Back-pressure

Subscriptions have a queue of `SubscribeBuffer` (16). The owner's non-blocking send fails when it is full: the listener returns BUSY and
the core answers BUSY or refuses the message (spec 7.2; counter REFUSED_BUSY), so a slow subscriber costs the sender's resends and
never the owner's time. A message that the peer refuses BUSY nine times is lost (spec 6.6): a call or a stream item ends its call with
RESOURCE_EXHAUSTED, and an RITEM or GRANT of a served call raises STREAM_FAILED, on which the owner cancels the handler (the cause of its
context is that status), refuses its waiting RITEMs and sends the REPLY with the status, as the Kotlin layer does; a REPLY has no
completion, so its caller waits for its deadline. With several subscribers of one topic the owner asks each for room first: an acknowledged message is offered to
none when any is full (BUSY, sent again to all, so none loses it or gets it twice), a best-effort one to each that has room. Stream items: `Recv` calls `Consume` after the program took the item, so credit returns only when the program
is ready; `Send` waits for credit in the lane. There is no unbounded queue anywhere on the receive path.

## Session loss

On `TransportDown`, a missed retransmit budget, a peer restart (HELLO with a new nonce) or `Close` of the peer, the core emits an
event with one of the 8 causes. The owner then, in this order: ends every waiter in every lane and every call in flight with a
`StatusError` UNAVAILABLE (also `errors.Is(err, ErrUnavailable)`); cancels every handler `ctx`; ends every stream with UNAVAILABLE; keeps
subscriptions and handlers registered, because they are the program's, not the session's; and publishes `Event` on `Events()`. The link
goes back to HELLO by itself when the transport is up again; calls issued while it is not OPEN fail with `ErrNotOpen` unless the
caller used `WaitOpen`.

## Close and leaks

`Close` is idempotent and safe from any goroutine, including a handler. It: marks the link closed (new calls get `ErrClosed`); asks
the core to close (a best-effort CLOSE the writer sends if it can, within 100 ms); cancels the link's `ctx`; closes the transport only
if `Owned`; then **waits** for the reader, the writer, the owner and every handler goroutine. Channels returned to the program
(`Subscribe`, `Events`) are closed after the owner has stopped, so the program's ranges end. A handler that does not honour its `ctx`
delays `Close`; `Close` takes the context-free path and never blocks forever on the transport: the writer's `Send` gets the link's
`ctx`, which the transport must honour (see `design-transports.md`).

Leak test: every test of the root and the transports ends with `goleak.VerifyNone` (`go.uber.org/goleak` v1.3.0 is in the module cache),
and a test closes a link in each state (CLOSED, HELLO, ESTABLISHED, OPEN, mid-call, mid-stream, with a blocked send).

## Diagram wanted

The owner goroutine and its channels (commands in, units in, units out, events out, lanes); drawn later in the kit, not here.
