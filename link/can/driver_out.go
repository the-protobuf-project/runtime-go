package can

import (
	"errors"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can/isotp"
)

// retryMS is the wait before a frame that the port refused for room is offered again when no event of the
// port brings the next pass sooner.
const retryMS = 1

// toPort gives the port the next frame: the FC first, then the frame that the port refused last time, then the
// next frame of the unit. A write that the port refuses has one answer for each way (spec.md 4.8, "A frame that
// the port refuses"; see [Driver.refused]).
func (d *Driver) toPort(now uint64) {
	d.retryAt = isotp.NoTime
	if d.held != nil && d.tx.Idle() { // the transfer ended (N_As, a transport down) while the frame waited
		d.held = nil
	}
	if !d.up || d.inflight {
		return
	}
	fc, data := d.fcPending, d.fc[:]
	switch {
	case fc:
		if !d.fcWait {
			d.fcWait, d.fcAt = true, now // N_Ar runs from the first offer
		}
	case d.held != nil:
		data = d.held
	default:
		var ok bool
		if data, ok = d.tx.Next(now); !ok { // N_As runs from this call
			return
		}
	}
	d.seq++
	err := d.port.Write(Frame{ID: d.o.tx, Ext: d.o.ext, FD: d.o.fd, BRS: d.o.brs, Data: data}, d.seq)
	if err != nil {
		d.refused(now, err, fc, data)
		return
	}
	d.inflight, d.curFC, d.fcPending, d.held = true, fc, false, nil
}

// refused answers a write that the port refused. WOULD_BLOCK (the queue has no room) is no failure: the frame
// stays with the engine and is offered again at the next pass, and N_As (N_Ar for an FC) goes on from the first
// offer, so a queue that stays full ends the transfer (the reception) by the timeout. UNSUPPORTED (a format
// the port lacks) ends the transfer or the reception at once and is counted CAN_N_AS (CAN_N_AR), since a frame
// the port will not take is a frame never confirmed as sent. Any other error is IO (the controller is in
// bus-off or stopped): the transfer or the reception ends, nothing is counted here, the state event of the
// port takes the transport down and counts CAN_BUS_OFF, and the frame is not offered again.
func (d *Driver) refused(now uint64, err error, fc bool, data []byte) {
	if errors.Is(err, ErrQueueFull) {
		d.retryAt = now + retryMS
		if !fc {
			d.held = data
		}
		return
	}
	unsupported := errors.Is(err, link.ErrUnsupported)
	if fc {
		d.ctr.NAr += b2u(unsupported)
		d.rx.Abort()
		d.fcPending, d.fcWait, d.fcAt = false, false, isotp.NoTime
		return
	}
	d.ctr.NAs += b2u(unsupported)
	d.tx.Abort()
	d.held = nil
}
