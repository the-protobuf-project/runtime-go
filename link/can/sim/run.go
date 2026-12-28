package sim

import "github.com/the-protobuf-project/runtime-go/link/can"

// Stepper is anything with a pass at a time: a [can.Driver].
type Stepper interface{ Pass(now uint64) }

// Run moves the bus to the time now (milliseconds of the test's clock): the frames that end
// within that millisecond are delivered, and a frame that is written meanwhile may start. In immediate
// mode there is no time and Run only drains the receive queues and applies recoveries.
func (b *Bus) Run(now uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nowUs = now * 1000
	for _, n := range b.nodes {
		if n.backAt != noTime && n.backAt <= b.nowUs+1000 {
			n.recovered()
		}
		if n.drainMs > 0 && now%n.drainMs == 0 {
			n.drain()
		}
	}
	if !b.immediate {
		b.pump(b.nowUs + 1000)
	}
}

// RunFor advances the clock ms milliseconds, one at a time, and in each runs the bus and the
// steppers alternately six times, so that a frame, its confirmation, the answer and the next frame
// all fit in one millisecond when the bus has the time (the loop of the C tests).
func (b *Bus) RunFor(c *Clock, ms int, steppers ...Stepper) {
	for i := 0; i < ms; i++ {
		c.Advance(1)
		now := c.Now()
		for round := 0; round < 6; round++ {
			b.Run(now)
			for _, s := range steppers {
				s.Pass(now)
			}
		}
	}
}

const errorFrameBits = 20

// pump starts and ends transmissions until the bus is idle or the next event is at or after limitUs.
func (b *Bus) pump(limitUs uint64) {
	for {
		if b.cur == nil && !b.start(limitUs) {
			return
		}
		if b.cur == nil {
			continue
		}
		if b.cur.endUs >= limitUs && !b.immediate {
			return
		}
		if !b.finish() && b.immediate {
			return // nobody acknowledged: the frame stays queued, and nothing here would end the retries
		}
	}
}

// start arbitrates among the frames at the head of the queues of the nodes that are on the bus. It
// is false when nothing is ready before limitUs.
func (b *Bus) start(limitUs uint64) bool {
	var ready []*Node
	at := noTime
	for _, n := range b.nodes {
		if (n.state == can.ErrorActive || n.state == can.ErrorPassive) && len(n.txq) > 0 {
			ready = append(ready, n)
			at = min(at, n.txq[0].enqUs)
		}
	}
	if len(ready) == 0 {
		return false
	}
	startUs := max(b.freeUs, at)
	if startUs >= limitUs && !b.immediate {
		return false
	}
	win := make([]*Node, 0, 2)
	for _, n := range ready {
		switch {
		case n.txq[0].enqUs > startUs && !b.immediate:
		case len(win) == 0 || wins(n.txq[0].f, win[0].txq[0].f):
			win = append(win[:0], n)
		case same(n.txq[0].f, win[0].txq[0].f):
			win = append(win, n)
		}
	}
	if len(win) > 1 { // one identifier at once: a bit error at both (a fault of the deployment)
		for _, n := range win {
			n.errored(8)
		}
		b.freeUs = startUs + uint64(errorFrameBits)*1_000_000/uint64(b.rate)
		b.busyUs += b.freeUs - startUs
		return true
	}
	f := win[0].txq[0].f
	b.cur = &flight{n: win[0], f: f, startUs: startUs, endUs: startUs + micros(f, b.rate, b.dataRate, b.stuffing)}
	return true
}

// finish ends the frame on the bus: the ACK slot, the confirmation and the delivery. It is false
// when no node set the ACK.
func (b *Bus) finish() bool {
	c := b.cur
	b.cur = nil
	b.freeUs = c.endUs
	b.busyUs += c.endUs - c.startUs
	var hearers []*Node
	for _, n := range b.nodes {
		if n != c.n && (n.state == can.ErrorActive || n.state == can.ErrorPassive) {
			hearers = append(hearers, n)
		}
	}
	n := c.n
	if len(n.txq) == 0 || len(hearers) == 0 { // no node set the ACK: an error, and the controller tries again
		if len(n.txq) > 0 {
			n.ackError()
			b.freeUs += uint64(errorFrameBits) * 1_000_000 / uint64(b.rate)
		}
		return false
	}
	q := n.txq[0]
	n.txq = n.txq[1:]
	n.tec = max(n.tec-1, 0)
	if n.state == can.ErrorPassive && n.tec < 128 {
		n.setState(can.ErrorActive)
	}
	n.emit(can.Event{Kind: can.EvSent, Tag: q.tag, OK: true})
	n.last = &c.f
	if b.record {
		b.frames = append(b.frames, Logged{c.endUs, n.idx, c.f})
	}
	if f, ok := b.faults.apply(n.idx, c.f, c.endUs); ok {
		for _, h := range hearers {
			h.receive(f)
		}
	}
	return true
}

// receive puts a frame in the receive queue, or lost when it is full.
func (n *Node) receive(f can.Frame) {
	if n.drainMs == 0 || n.b.immediate {
		n.emit(can.Event{Kind: can.EvFrame, Frame: f})
		return
	}
	if n.rxCap > 0 && len(n.rxq) >= n.rxCap {
		n.lost++
		return
	}
	n.rxq = append(n.rxq, f)
}

// drain gives the application what the receive queue holds, and one overrun for what it lost.
func (n *Node) drain() {
	for _, f := range n.rxq {
		n.emit(can.Event{Kind: can.EvFrame, Frame: f})
	}
	n.rxq = nil
	if n.lost > 0 {
		n.emit(can.Event{Kind: can.EvOverrun, Count: n.lost})
		n.lost = 0
	}
}
