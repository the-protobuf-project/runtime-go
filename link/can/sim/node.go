package sim

import (
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can"
)

type queued struct {
	f     can.Frame
	tag   uint32
	enqUs uint64
}

// Node is one device on the bus, and a [can.Port].
type Node struct {
	b       *Bus
	idx     int
	caps    can.Caps
	state   can.State
	tec     int
	txq     []queued
	txCap   int
	evs     []can.Event
	notify  chan struct{}
	rxCap   int // frames the receive queue holds; 0 is no limit
	drainMs uint64
	rxq     []can.Frame
	lost    uint32
	autoUs  uint64 // bus-off recovery by itself after this long; 0: manual
	backAt  uint64 // when the node leaves bus-off
	last    *can.Frame
}

var _ can.Port = (*Node)(nil)

// Node adds a node: error active, CAN FD, a transmit queue of 16 frames, a receive queue with no limit.
func (b *Bus) Node() *Node {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := &Node{b: b, idx: len(b.nodes), caps: can.CapFD | can.CapFIFO, state: can.ErrorActive, txCap: 16,
		notify: make(chan struct{}, 1), backAt: noTime}
	b.nodes = append(b.nodes, n)
	return n
}

const noTime = ^uint64(0)

// Index is the number of the node on the bus, from 0.
func (n *Node) Index() int { return n.idx }

// SetRxQueue limits the receive queue to q frames that the application takes every drainMs
// milliseconds (manual mode): a frame that finds it full is lost and reported as one overrun.
func (n *Node) SetRxQueue(q int, drainMs uint64) {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	n.rxCap, n.drainMs = q, drainMs
}

// SetTxQueue sets the frames the transmit queue holds (16 at first); a Write that finds it full is [can.ErrQueueFull].
func (n *Node) SetTxQueue(q int) {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	n.txCap = q
}

// SetCaps sets what the node says it can do; no CapFD makes it a classic controller.
func (n *Node) SetCaps(c can.Caps) {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	n.caps = c
}

// SetAutoRecover makes the node leave bus-off by itself after d microseconds (0: by Recover only).
func (n *Node) SetAutoRecover(us uint64) {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	n.autoUs = us
	if us > 0 {
		n.caps |= can.CapAutoRecover
	} else {
		n.caps &^= can.CapAutoRecover
	}
}

// Caps says what the node can do.
func (n *Node) Caps() can.Caps {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	return n.caps
}

// State is the state of the node.
func (n *Node) State() can.State {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	return n.state
}

// Notify has a token in it when Next may have an event.
func (n *Node) Notify() <-chan struct{} { return n.notify }

// Close does nothing: a simulated node has nothing to release.
func (n *Node) Close() error { return nil }

// Next gives the next event.
func (n *Node) Next() (can.Event, bool) {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	if len(n.evs) == 0 {
		return can.Event{}, false
	}
	ev := n.evs[0]
	n.evs = n.evs[1:]
	return ev, true
}

// Write queues a copy of the frame. In immediate mode it is on the bus before Write returns.
func (n *Node) Write(f can.Frame, tag uint32) error {
	b := n.b
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case n.state == can.BusOff || n.state == can.Stopped:
		return can.ErrBusOff
	case f.FD && n.caps&can.CapFD == 0:
		return fmt.Errorf("sim: classic controller: %w", link.ErrUnsupported)
	case len(n.txq) >= n.txCap:
		return can.ErrQueueFull
	}
	f.Data = append([]byte(nil), f.Data...)
	n.txq = append(n.txq, queued{f, tag, b.nowUs})
	if b.immediate {
		b.pump(noTime)
	}
	return nil
}

// Abort drops the frames not yet on the bus; each reports that it was dropped. The frame on the bus goes on.
func (n *Node) Abort() int {
	b := n.b
	b.mu.Lock()
	defer b.mu.Unlock()
	keep := 0
	if b.cur != nil && b.cur.n == n {
		keep = 1
	}
	dropped := n.txq[keep:]
	n.txq = n.txq[:keep]
	for _, q := range dropped {
		n.emit(can.Event{Kind: can.EvSent, Tag: q.tag})
	}
	return len(dropped)
}

// Recover asks the node to leave bus-off: it is error active after 128 times 11 recessive bits.
func (n *Node) Recover() error {
	b := n.b
	b.mu.Lock()
	defer b.mu.Unlock()
	if n.state != can.BusOff {
		return can.ErrBadState
	}
	n.backAt = b.nowUs + uint64(128*11)*1_000_000/uint64(b.rate)
	if b.immediate {
		n.recovered()
	}
	return nil
}

// emit appends an event and wakes the reader; the bus is locked.
func (n *Node) emit(ev can.Event) {
	n.evs = append(n.evs, ev)
	select {
	case n.notify <- struct{}{}:
	default:
	}
}

// setState changes the state and tells the reader; the bus is locked.
func (n *Node) setState(s can.State) {
	if n.state != s {
		n.state = s
		n.emit(can.Event{Kind: can.EvState, State: s})
	}
}
