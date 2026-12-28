package sim

import (
	"time"

	"github.com/the-protobuf-project/runtime-go/link/can"
)

// errored adds to the transmit error count: error passive at 128, bus-off at 256.
func (n *Node) errored(by int) {
	n.tec += by
	switch {
	case n.tec >= 256:
		n.goBusOff()
	case n.tec >= 128:
		n.setState(can.ErrorPassive)
	}
}

// ackError is a frame that no node acknowledged: the count goes up to 128 and no further, so a node
// alone on the bus is error passive for ever and never bus-off (from memory of the CAN specification).
func (n *Node) ackError() {
	if n.tec < 128 {
		n.errored(8)
		n.tec = min(n.tec, 128)
	}
}

// goBusOff takes the node off the bus: its queued frames are dropped and reported.
func (n *Node) goBusOff() {
	n.setState(can.BusOff)
	n.dropAll()
	if n.autoUs > 0 {
		n.backAt = n.b.nowUs + n.autoUs
		if n.b.immediate { // no Run in this mode: the time is the machine's
			time.AfterFunc(time.Duration(n.autoUs)*time.Microsecond, n.autoBack)
		}
	}
}

// autoBack is the end of an automatic recovery in immediate mode.
func (n *Node) autoBack() {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	if n.state == can.BusOff {
		n.recovered()
	}
}

func (n *Node) dropAll() {
	for _, q := range n.txq {
		n.emit(can.Event{Kind: can.EvSent, Tag: q.tag})
	}
	n.txq = nil
	if n.b.cur != nil && n.b.cur.n == n {
		n.b.cur = nil
	}
}

// recovered brings the node back: error active with the counts cleared.
func (n *Node) recovered() {
	n.backAt, n.tec = noTime, 0
	n.setState(can.ErrorActive)
}

// BusOff takes the node off the bus now, as the controller does at 256 errors. It leaves by itself after
// the time of [Node.SetAutoRecover] if that is set, and otherwise by [Node.Recover].
func (n *Node) BusOff() {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	n.goBusOff()
}

// Stop stops the controller, as the application or the platform does; [Node.Start] starts it.
func (n *Node) Stop() {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	n.setState(can.Stopped)
	n.dropAll()
}

// Start starts a stopped controller: error active.
func (n *Node) Start() {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	if n.state == can.Stopped {
		n.recovered()
	}
}

// Passive puts the node in error passive, as a noisy bus does.
func (n *Node) Passive() {
	n.b.mu.Lock()
	defer n.b.mu.Unlock()
	n.tec = 128
	n.setState(can.ErrorPassive)
}
