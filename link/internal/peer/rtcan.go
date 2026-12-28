package peer

import (
	"strconv"

	"github.com/the-protobuf-project/runtime-go/link/can"
	"github.com/the-protobuf-project/runtime-go/link/core"
)

// The CAN mode of the real-time peer ("--can-udp LOCAL_PORT PEER_PORT [--fd]"): the units of the core cross as ISO-TP
// messages of the CAN binding (spec.md section 4.8) over a UDP frame port on 127.0.0.1, one CAN frame in each datagram.
// The init line has FLAGS 5 (boundaries and ordered) and UNIT the unit size U, 24 to 65535. The role A sends on the
// 11-bit identifier 0x100 and receives on 0x101, the role B the other way round; the frames are classic with 8 data bytes, or
// with --fd CAN FD with 64 and the bit rate switch; BS and STmin are 0 in the flow control frames.
const (
	idA = 0x100
	idB = 0x101
)

// canSide is the CAN binding of one peer: the port and the driver that joins it to the engine.
type canSide struct {
	port can.Port
	drv  *can.Driver
}

// inited reports whether init made a link.
func (r *rtPeer) inited() bool { return r.conn != nil || r.can != nil }

// initCAN opens the frame port and the driver; the core is brought up when the driver says that the transport is up.
func (r *rtPeer) initCAN(p initParams, c *core.Core, series *nonces) bool {
	tx, rx := uint32(idA), uint32(idB)
	if p.role != 0 {
		tx, rx = rx, tx
	}
	port, err := can.OpenUDP("127.0.0.1:"+strconv.Itoa(r.local), "127.0.0.1:"+strconv.Itoa(r.remote))
	if err != nil {
		r.print("err cannot open the UDP socket on port " + strconv.Itoa(r.local))
		return false
	}
	opts := []can.Option{can.WithIDs(tx, rx), can.WithUnitSize(int(p.unit)), can.WithMaxPacket(p.config().MaxPacket)}
	if r.cfg.fd {
		opts = append(opts, can.WithFD(true))
	}
	drv, err := can.NewDriver(port, opts...)
	if err != nil {
		_ = port.Close()
		r.print("err init failed: " + ascii(err.Error()))
		return false
	}
	r.h.core, r.h.params, r.h.nonces, r.can = c, &p, series, &canSide{port: port, drv: drv}
	return true
}

// pumpCAN runs the timers and the driver, gives the core the units and the ups and downs that the driver has, hands the driver
// the unit the core wants to send when no other is on its way, and offers the waiting commands, until nothing moves.
func (r *rtPeer) pumpCAN() {
	k, d := r.h.core, r.can.drv
	_ = k.Tick(r.now)
	buf := make([]byte, k.WireUnitSize())
	for {
		d.Pass(r.now)
		moved := false
		for n, ok := d.Peek(); ok; n, ok = d.Peek() {
			switch n.Kind {
			case can.NoticeUp:
				_ = k.TransportUp(r.h.nonces.next(), r.now)
			case can.NoticeDown:
				_ = k.TransportDown(r.now)
			default:
				_ = k.Receive(n.Unit, r.now)
			}
			d.Pop()
			moved = true
		}
		took := r.offer()
		sent := false
		if d.Up() && d.Idle() {
			if n, err := k.PollSend(buf, r.now); err == nil && n > 0 {
				sent = d.Offer(buf[:n]) == nil
			}
		}
		if !moved && !took && !sent {
			return
		}
	}
}
