package can

import "github.com/the-protobuf-project/runtime-go/link/can/isotp"

// Pass takes the events of the port, runs the four timers and the recovery from bus-off, and
// hands the port the next frame when it has none: an FC before a CF, one frame of the identifier at
// a time (spec.md 4.8, Sender). now is the time of the clock in milliseconds.
func (d *Driver) Pass(now uint64) {
	for {
		ev, ok := d.port.Next()
		if !ok {
			break
		}
		switch ev.Kind {
		case EvFrame:
			d.onFrame(now, ev.Frame)
		case EvSent:
			d.onSent(now, ev)
		case EvState:
			d.onState(now, ev.State)
		case EvOverrun:
			n := max(ev.Count, 1)
			d.ctr.RxOverrun += uint64(n)
			d.notes = append(d.notes, Note{Kind: NoteOverrun, Count: ev.Count})
		}
	}
	d.timers(now)
	d.toPort(now)
}

// Due is the time the driver next needs a pass (a timer, STmin, a recovery), or [isotp.NoTime].
func (d *Driver) Due() uint64 {
	t := min(d.tx.Due(), d.rx.Due(), d.recoverAt)
	if d.fcWait && d.fcAt != isotp.NoTime {
		t = min(t, d.fcAt+isotp.TimeoutMS)
	}
	return t
}

// onFrame: only the peer's identifier in this link's format is the engine's; a frame of the other
// kind of format (FD on a classic link, classic on an FD one) is counted and ignored.
func (d *Driver) onFrame(now uint64, f Frame) {
	if !d.up || f.ID != d.o.rx || f.Ext != d.o.ext {
		return
	}
	d.peerSeen, d.backoff = true, uint64(d.o.minWait.Milliseconds())
	if f.FD != d.o.fd {
		d.ctr.BadFrame++
		return
	}
	if len(f.Data) != 0 && f.Data[0]>>4 == 3 { // an FC is for the transfer
		d.tx.FC(now, f.Data)
		return
	}
	out := d.rx.Frame(now, f.Data, len(d.queue) < d.o.handOver)
	if out.HasFC {
		d.fc, d.fcPending = out.FC, true
	}
	if out.Unit != nil {
		d.queue = append(d.queue, append([]byte(nil), out.Unit...))
	}
}

// onSent: a frame is on the bus (or was dropped). A tag that is not the frame at the port is a
// frame that an abort dropped from the count and that went out all the same: it is ignored.
func (d *Driver) onSent(now uint64, ev Event) {
	if !d.inflight || ev.Tag != d.seq {
		return
	}
	d.inflight = false
	switch {
	case d.curFC:
		d.fcWait, d.fcAt = false, isotp.NoTime
		if ev.OK && d.up {
			d.rx.FCSent(now)
		}
	case ev.OK && d.up:
		d.tx.Sent(now)
	}
}

// goDown: everything of the unit under way is dropped and the port is told to abort its queue.
func (d *Driver) goDown() {
	d.tx.Abort()
	d.rx.Abort()
	d.queue, d.fcPending, d.fcWait, d.fcAt, d.inflight = nil, false, false, isotp.NoTime, false
	d.port.Abort()
	if d.up {
		d.up = false
		d.downNote, d.upNote = !d.upNote, false // an Up not yet reported is cancelled
		d.notes = append(d.notes, Note{Kind: NoteDown})
	}
}

func (d *Driver) onState(now uint64, s State) {
	if s == BusOff || s == Stopped {
		d.busOff = s == BusOff
		d.ctr.BusOff += b2u(d.busOff)
		d.goDown()
		if d.busOff && d.port.Caps()&CapAutoRecover == 0 {
			d.recoverAt = now + d.backoff
			if !d.peerSeen {
				d.backoff = min(d.backoff*2, uint64(d.o.maxWait.Milliseconds()))
			}
			d.peerSeen = false
		}
		return
	}
	if s == ErrorPassive {
		d.ctr.Passive++
		d.notes = append(d.notes, Note{Kind: NotePassive})
	}
	if !d.up { // back from bus-off or stopped: a new transport up, a new session
		d.up, d.busOff, d.recoverAt = true, false, isotp.NoTime
		d.upNote = true // a Down not yet reported goes first
		d.notes = append(d.notes, Note{Kind: NoteUp})
	}
}

func (d *Driver) timers(now uint64) {
	as, ar := d.ctr.NAs, d.ctr.NAr
	d.tx.Tick(now)
	d.rx.Tick(now)
	if d.fcWait && d.fcAt != isotp.NoTime && now-d.fcAt >= isotp.TimeoutMS { // N_Ar
		d.ctr.NAr++
		d.rx.Abort()
		d.fcWait, d.fcAt = false, isotp.NoTime
	}
	if d.ctr.NAs != as || d.ctr.NAr != ar { // a frame is stuck in the port: the trailer makes it harmless if it goes out later
		d.port.Abort()
		d.inflight = false
	}
	if !d.up && d.busOff && d.recoverAt != isotp.NoTime && now >= d.recoverAt {
		d.recoverAt = isotp.NoTime
		d.notes = append(d.notes, Note{Kind: NoteRecover})
		if d.port.Recover() != nil {
			d.recoverAt = now + d.backoff
		}
	}
}

// toPort gives the port the next frame: the FC first, then the next frame of the unit.
func (d *Driver) toPort(now uint64) {
	if !d.up || d.inflight {
		return
	}
	fc, data := d.fcPending, d.fc[:]
	if !fc {
		var ok bool
		if data, ok = d.tx.Next(now); !ok {
			return
		}
	}
	d.seq++
	err := d.port.Write(Frame{ID: d.o.tx, Ext: d.o.ext, FD: d.o.fd, BRS: d.o.brs, Data: data}, d.seq)
	switch {
	case err == nil:
		d.inflight, d.curFC, d.fcPending = true, fc, false
		if fc {
			d.fcWait, d.fcAt = true, now
		}
	case !fc: // the port refused: this unit is lost, as on any binding that is not reliable
		d.tx.Abort()
	}
}
