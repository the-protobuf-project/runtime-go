# CAN

The Link transport over a CAN bus (spec 4.8), with Link's own ISO-TP engine in [`isotp`](isotp) and a simulated bus in [`sim`](sim). The snippet ran on 2026-12-28 on one computer.

## Two links on the simulated bus

`can.Use` takes a frame port. This opens two links on the simulated bus:

```go
bus := sim.NewBus(500000, sim.WithImmediate())
a, _ := can.Use(bus.Node(), cfg, can.WithIDs(0x120, 0x121))
b, _ := can.Use(bus.Node(), cfg, can.WithIDs(0x121, 0x120))
```

A publish of `over can` arrived. The numbers of the simulation (bit timing, error counts, arbitration) are not those of a real bus. Bus-off ends the session; the binding asks the controller to recover after 1 s, doubling to 60 s, and the recovery is a new session. `can.OpenSocketCAN` (Linux only) and `can.OpenSlcan` open a real interface; nothing opened one yet.
