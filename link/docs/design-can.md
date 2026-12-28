# Link for Go: the CAN binding (link#23)

Status: designed and built 2026-12-28, in the order of "Order" below. spec.md section 4.8 is the contract, api.md section 7.4 the plan this note follows where it can and
departs from where it says so (last section). Nothing here ran on a CAN controller, a SocketCAN interface or an adapter: what ran is the simulated bus (`can/sim`)
and, for the end-to-end test, one UDP datagram for each frame on the loopback interface.

## Packages

| Package | Holds | Imports |
| --- | --- | --- |
| `can/isotp` | the engine of 4.8: split, the sender and the receiver, the four timers, flow control, WFTmax, the identifiers, the range checks, the counters. No goroutine, no clock, no port: bytes in, bytes out, the time given | `core` (the error) |
| `can` | the frame port (below), the driver that joins a port to one engine, the transport for `link.Start`, `Connect`, `Use`, the options, the counters, the clocks, and the ports as source: SocketCAN (`linux`), slcan, UDP frames | `link`, `transport`, `isotp`, `serial`, `x/sys/unix` on Linux |
| `can/sim` | the simulated bus for tests: nodes that are ports, a manual clock | `can` |

## The frame port

One interface, in `can`, that every port implements. It never blocks and never calls into Link (api.md 7.4).

```go
type Frame struct { ID uint32; Ext, FD, BRS bool; Data []byte } // Data: 0 to 8 bytes, with FD also 12 16 20 24 32 48 64
type Port interface {
    Caps() Caps                          // CapFD, CapFIFO (frames of one identifier leave in order), CapAutoRecover
    State() State                        // Stopped, ErrorActive, ErrorPassive, BusOff
    Write(f Frame, tag uint32) error     // queues a copy; ErrQueueFull, ErrBusOff, link.ErrUnsupported (a format it lacks)
    Next() (Event, bool)                 // the events in the order they happened: EvFrame, EvSent(tag, ok), EvState, EvOverrun(count)
    Notify() <-chan struct{}             // one token when Next may have an event (capacity 1)
    Abort() int                          // drops the frames not yet on the bus; best effort, returns how many
    Recover() error                      // leave bus-off now; ErrBadState when not in bus-off
    Close() error                        // only what the port opened
}
```

A port that cannot say when a frame is on the bus (no EvSent) is refused: N_As needs it. A port keeps an event queue and, when it is full, drops the new frame and later
reports one EvOverrun: nothing is lost without a word. A port serves one link; two links on one bus are two ports (two nodes of the bus, or two sockets), each with its
own identifiers. The router of api.md 7.4 that shares one port between links is not built.

## Options and their ranges

Every setting out of its range is refused by `Connect`, `Use` and `NewTransport` with `link.ErrInvalidArgument` (4.8, "A setting out of its range is refused"), before anything is opened, and no transport comes up.

| Option | Range | Default |
| --- | --- | --- |
| `WithIDs(tx, rx)`, `WithExtended()` | 11 bits: up to 0x7FF; 29 bits: up to 0x1FFFFFFF; tx and rx differ | required |
| `WithFixed(own, peer, p, q)` | addresses 0 to 255 and different, priorities 0 to 7; 29 bits | one of the two forms is required |
| `WithFD(brs)`, `WithTXDL(n)` | n: 8 for classic; 8 12 16 20 24 32 48 64 for FD; BRS only with FD | classic; FD: BRS on, TX_DL 64 |
| `WithUnitSize(u)` | 24 to 65535 | 244 |
| `WithBlockSize(bs)`, `WithSTmin(ms)` | BS 0 to 255; STmin 0 to 127, whole milliseconds (128 and the codes 241 to 249 are refused) | 0, 0 |
| `WithMaxPacket(n)` | 20 to 65531 | `cfg.MaxPacket` of the link when set, else u - 4 |
| `WithRecovery(min, max)` | min at least 1 s, max at least min | 1 s, 60 s |
| `WithHandOver(n)` | H of 4.8: 1 to 64 complete units waiting for Link | 4 (a channel) |
| `WithBitRate(bps)` | the rates of slcan (10000 to 1000000); other ports leave the rate to the interface | 500000 |
| `WithClock`, `WithStats`, `WithOnNote`, `WithRequire` | a clock (below); counters; a function told of bus events (a `Note`); required facts (Reliable and Integrity are refused by name with `transport.MissingError`) | real clock |

## Where the engine sits, goroutines and timers

`can.Driver` joins one port to one engine (a sender and a receiver of `isotp`) and has no goroutine and no clock: `Pass(now)` takes the port's events, runs the four
timers, hands the port the next frame (an FC before a CF, one frame of the identifier at a time unless the port has CapFIFO) and returns; `Due()` says when it next
needs a pass. It is the C driver's `tpp_can_drv_pass`, and the tests of the engine on the simulated bus step it on the manual clock without a goroutine.
`can.Transport` is a `transport.Transport` over a Driver with one goroutine of its own: it waits on the port's `Notify`, on a unit offered by `Send`, on the alarm of
`Due()` and on close, and runs `Pass`. The events for Link (Up with the unit size U, Received, Down) leave through the one channel `Events()`, in order. Link's own goroutines
never run engine code, and the engine never calls Link.

- Hand-over: H units, `WithHandOver`, 1 to 64, 4 by default. 4.8 says 1 for a binding in which Link takes each complete unit before the binding handles the next frame from the port (the C driver: a call), and 4 for any other, such as one that hands over by a queue; this one hands over by a channel (a queue read by Link's goroutine), so its default is 4 (it was 1 from 2026-12-28 for an hour, as 4.8 then said, and 4 before). A complete unit waits in the driver until Link takes it from `Events()`; a unit that completes when H wait is dropped and
  counted CAN_RX_FULL, and an FF that finds H waiting is answered FC OVFLW, the sender's transfer ends (CAN_FC_ABORT) and Link repairs the unit (4.8, Receiver). What H of 1 costs here: the channel is read by Link's goroutine, so a unit waits
  for it while the driver goes on with the port's events. Two links on the bus of immediate mode, no loss, the soak workload (600 messages, both directions, ack timeout 40 ms), four runs each, classic frames:
  H 1: 4.5 to 6.2 s, 1,166 to 1,265 CAN_RX_FULL, 1,030 to 1,128 CAN_FC_ABORT; H 2: 0.6 to 0.8 s, 63 to 113 and 50 to 87; H 4: 0.3 s, 4 to 20 and 3 to 17 (FD frames: the same order). One direction alone has none of it, and on the
  manual clock with each unit taken at once, as the C driver does by a call, H of 1 loses nothing in 2 s of two saturated senders (`TestHandOverOfOneIsEnoughWhenLinkTakesAtOnce`, which sets 1). So the default here is 4 and the soak tests use it; one soak test sets H of 1
  (`TestSessionOverClassicFrames`) and takes about 5 s.
- A frame that the port refuses (4.8, "A frame that the port refuses"; `Driver.refused`): `ErrQueueFull` (WOULD_BLOCK) keeps the frame with the driver, offered again at every pass (`Due` asks for one in 1 ms), N_As (N_Ar for an FC) running from the first offer, so a
  queue that stays full ends the transfer or the reception by the timeout and a pending FC is dropped at N_Ar; `link.ErrUnsupported` ends the transfer or the reception at once and counts CAN_N_AS (CAN_N_AR); any other error is IO (bus-off, stopped): it ends them,
  counts nothing, the frame is not offered again, and the state event of the port takes the transport down and counts CAN_BUS_OFF.
- `Send(ctx, unit)` returns when the engine is idle and has taken the unit (the next packet is asked of the core only then); it waits while a transfer runs, returns nil at once for a unit
  that meets no transport (down), and ends with ctx or Close. A unit of 0 bytes or above U is refused (`ErrUnitTooLarge`).
- Time: a `can.Clock` has `Now()` in milliseconds and an alarm; the real clock is the default and `sim.Clock` is advanced by the test. The engine's four timeouts are the 1000 ms of 4.8 on whichever
  clock the driver has. Link keeps its own clock and timers (a limit of this runtime: its owner goroutine waits on real timers), so a test that has Link above the bus runs on the real clock.

## What Connect and Use mean here

`Connect(ctx, name, cfg, opts...)` opens the port named `name` and owns it (closing the link closes the port): an interface of SocketCAN ("can0", Linux), "slcan:/dev/cu.usbmodem1101[@baud]" for an adapter, "udp:LOCAL,PEER"
(host:port, the frames of the end-to-end test); any other name, and SocketCAN off Linux, is `link.ErrUnsupported`. `Use(port, cfg, opts...)` borrows a `Port` the caller made and never closes it. Both
check the options, then the facts (`transport.Check`), then `link.Start`. The facts are Boundaries and Ordered, not Integrity and not Reliable: the CRC trailer, the progress ACKs and the window are Link's. A port
without CapFD and `WithFD` is `link.ErrUnsupported`. `Connect` returns when the port is open, not when the session is.

## Errors and counters

`link.ErrInvalidArgument` for a setting (and for a split of a unit of 0 bytes or above 65535); `link.ErrUnsupported` for a format the port lacks, a fact required and absent, a name no port opens. A write that the port refuses is answered as above (a full queue is offered again; UNSUPPORTED is counted CAN_N_AS; IO ends the transfer and the state event counts CAN_BUS_OFF), and the unit that it ends is repaired by Link. The twelve counters of 4.8 (CAN_BAD_FRAME to CAN_BUS_OFF) are `can.Stats`, atomics that
the goroutine of the transport updates after each pass; `isotp.Counters` is the engine's copy. Bus-off and STOPPED are Down and the session is lost with TRANSPORT_DOWN; recovery is a new Up and a new session;
a port without CapAutoRecover is asked after 1 s and the wait doubles to 60 s at each bus-off that follows with no frame of the peer between.

## The simulated bus (`can/sim`)

A bus of n nodes at a bit rate; each node is a `can.Port`. It has arbitration by identifier (an 11-bit identifier beats a 29-bit one with the same base), the bits of every frame counted (47 + 8n, 67 + 8n, with stuffing as a switch), the ACK slot (a node alone gets none),
the error counters and four states, bus-off by a call and its recovery (by itself after a time, or by `Recover`), a receive queue of q frames per node that overruns when the node looks late, loss (every k-th frame of a node, a rate drawn from a seed, the next frame of a node,
all frames of an identifier), corruption that the frame CRC does not see (a byte of the data changed) and an old frame sent again (`Replay`); stuffing is a switch (`WithStuffing`). Two modes: manual (the test calls `Run(now)` on `sim.Clock`, bit times are kept and the run is exact) and immediate (a frame is delivered when it is written; Link tests use it on the real clock).

## Ports as source, all NOT RUN

- SocketCAN (`socketcan_linux.go`, `socketcan_frame.go`, tag linux; `OpenSocketCAN`; `x/sys/unix` v0.50.0, which has AF_CAN, SockaddrCAN, CAN_RAW_FD_FRAMES, CAN_RAW_RECV_OWN_MSGS, CAN_RAW_ERR_FILTER, CAN_ERR_*): from memory of the kernel's documentation, a
  CAN_RAW socket bound to the interface; 16-byte `can_frame` and 72-byte `canfd_frame`; the own-message echo with the flag MSG_CONFIRM is EvSent; error frames give EvState and EvOverrun. It compiles for Linux (`GOOS=linux GOARCH=amd64 go vet ./can/...`) and has never opened a socket.
- slcan (`slcan.go`, `slcan_open.go`, `slcan_codec.go`; `OpenSlcan`, `NewSlcan`; the name `slcan:path[@serial-baud]` with `WithBitRate` for the bus): the Lawicel text protocol, **all of it from memory**: classic frames only; `S0` to `S8` set the bit rate (S6 is 500 kbit/s), `O` opens, `C` closes, `Z0` no time stamps; `tIIILDD..` and `TIIIIIIIILDD..` end with CR and are
  a frame of 11 and 29 bits; `rIIIL` and `RIIIIIIIIL` are remote frames and are ignored; the adapter answers CR to a command, BEL to an error, `z` CR to a sent 11-bit frame and `Z` CR to a 29-bit one. The port takes `z`/`Z` as EvSent, so N_As ends when the adapter has queued the frame and not when it is on the bus
  (a weaker confirmation than 4.8 asks for: the sender's timers still work, but "on the bus" is the adapter's word); it cannot abort a queued frame, cannot see bus-off or an overrun, and says so in its State (always ErrorActive) and Abort (0). The line is the byte stream of `serial` through two exported functions added there (`serial.OpenBytes`, `serial.UseBytes`: `transport.Transport` of raw chunks).
- UDP frames (`udpport.go`, `udp_codec.go`; `OpenUDP`; this one ran): not a bus; two nodes on the loopback interface for the end-to-end test. One datagram is one frame, 6 header bytes and the data:

| Bytes | Field |
| --- | --- |
| 0 to 3 | identifier, u32 big-endian: the 11 or 29 bits, the upper bits 0 |
| 4 | flags: bit 0 EXT (29-bit), bit 1 FD, bit 2 BRS (only with FD); bits 3 to 7 are 0 |
| 5 | data length n: 0 to 8; with FD also 12 16 20 24 32 48 64 |
| 6 to 5 + n | the data |

  A receiver drops a datagram that is not 6 + n long, has a reserved bit, an identifier above its format, an n that the format lacks or BRS without FD (and does not count it as a CAN error: there are none). No arbitration, no ACK, no error states, no loss unless the loopback drops one; EvSent comes when the datagram is written; State is always ErrorActive.
  The same bytes are in the note of the lead folder so that the C side can build the port. The interop peer uses it: `linkpeer --can-udp LOCAL PEER [--fd]`, init FLAGS 5, role A sends on 0x100 and receives on 0x101, role B the other way round, 8 data bytes (classic) or 64 with BRS (FD), BS 0, STmin 0 (`internal/peer/rtcan.go`).

## Order

1 this note; 2 the engine and the 385 cases; 3 the transport; 4 the bus and its tests; 5 SocketCAN and slcan; 6 UDP frames and the peer (`linkpeer --can-udp`); 7 the README.

## What differs from api.md 7.4 and from the C build

No router (one port, one link); no cap on the port's queue other than the port's own; the Go port is an interface with `Next` and `Notify` instead of a struct of C calls; a hand-over of 4 units by default, where C has 1 (4.8: 1 where Link takes each unit by a call, 4 where the hand-over is a queue or a channel, as here; see Hand-over above); STmin also holds across a block boundary, measured from the last CF
(C sends the first CF after a CTS at once and must change, 4.8); Link's timers are real, so tests with Link above the bus run on the real clock (the C tests run Link on virtual time) and the overrun test is at the driver, on virtual time; the refused write is as 4.8 says (the C build must change to it too); slcan's EvSent is the adapter's confirmation, not "on the bus".
No case of can.linkvec disagreed with 4.8, and no sentence of 4.8 could not be built. Three rules of 4.8 that no function case can express (no step for time, no port) are tested here instead: STmin across a block (`isotp/stmin_test.go`, `TestStminAndBlockSizeAreTheReceiversChoice`), the hand-over H (`can/handover_test.go`, `TestOutOfRangeSettingsAreRefused`) and the refused write (`refused_test.go`, `refusedfc_test.go`, `refusedbus_test.go`: a scripted port and the simulated bus).
