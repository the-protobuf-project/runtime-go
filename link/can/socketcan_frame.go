//go:build linux

package can

import (
	"encoding/binary"

	"golang.org/x/sys/unix"
)

// The flags of a canfd_frame (from memory of linux/can.h): bit rate switch and error state.
const canfdBRS = 0x01

// encodeSocketFrame makes the 16-byte can_frame, or the 72-byte canfd_frame of an FD frame (native byte order: little endian here, the
// kernel's structure is in host order; the sockets of this port are for the machines that run Linux on little-endian CPUs).
func encodeSocketFrame(f Frame) []byte {
	id := f.ID
	if f.Ext {
		id |= unix.CAN_EFF_FLAG
	}
	size := 16
	if f.FD {
		size = 72
	}
	b := make([]byte, size)
	binary.LittleEndian.PutUint32(b, id)
	b[4] = byte(len(f.Data))
	if f.FD && f.BRS {
		b[5] = canfdBRS
	}
	copy(b[8:], f.Data)
	return b
}

// take turns what the socket gave into events: an echo is the confirmation of the oldest frame written, an error
// frame is a state or an overrun, a remote frame is ignored, anything else is a frame received.
func (p *SocketCAN) take(b []byte, own bool) {
	if len(b) != 16 && len(b) != 72 {
		return
	}
	id := binary.LittleEndian.Uint32(b)
	n := int(b[4])
	switch {
	case id&unix.CAN_ERR_FLAG != 0:
		p.errorFrame(id, b[8:])
	case own:
		p.mu.Lock()
		if len(p.tags) > 0 {
			tag := p.tags[0]
			p.tags = p.tags[1:]
			p.q.push(Event{Kind: EvSent, Tag: tag, OK: true})
		}
		p.mu.Unlock()
	case id&unix.CAN_RTR_FLAG != 0 || n > len(b)-8:
	default:
		f := Frame{Ext: id&unix.CAN_EFF_FLAG != 0, FD: len(b) == 72, Data: append([]byte(nil), b[8:8+n]...)}
		f.ID = id & unix.CAN_SFF_MASK
		if f.Ext {
			f.ID = id & unix.CAN_EFF_MASK
		}
		f.BRS = f.FD && b[5]&canfdBRS != 0
		p.q.push(Event{Kind: EvFrame, Frame: f})
	}
}

// errorFrame reads an error frame (from memory: the class is in the identifier, the controller detail in data[1]).
func (p *SocketCAN) errorFrame(id uint32, d []byte) {
	set := func(s State) {
		p.mu.Lock()
		changed := p.state != s
		p.state = s
		p.mu.Unlock()
		if changed {
			p.q.push(Event{Kind: EvState, State: s})
		}
	}
	switch {
	case id&unix.CAN_ERR_BUSOFF != 0:
		set(BusOff)
	case id&unix.CAN_ERR_RESTARTED != 0:
		set(ErrorActive)
	case id&unix.CAN_ERR_CRTL != 0 && len(d) > 1:
		if d[1]&unix.CAN_ERR_CRTL_RX_OVERFLOW != 0 {
			p.q.push(Event{Kind: EvOverrun})
		}
		switch {
		case d[1]&(unix.CAN_ERR_CRTL_TX_PASSIVE|unix.CAN_ERR_CRTL_RX_PASSIVE) != 0:
			set(ErrorPassive)
		case d[1]&unix.CAN_ERR_CRTL_ACTIVE != 0:
			set(ErrorActive)
		}
	}
}
