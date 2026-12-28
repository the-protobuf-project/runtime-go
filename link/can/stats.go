package can

import (
	"sync/atomic"

	"github.com/the-protobuf-project/runtime-go/link/can/isotp"
)

// Stats are the counters of the binding (spec.md 4.8), safe to read at any time. The
// goroutine of the transport updates them after each pass of the engine.
type Stats struct {
	BadFrame   atomic.Uint64 // CAN_BAD_FRAME
	Unexpected atomic.Uint64 // CAN_UNEXPECTED
	Seq        atomic.Uint64 // CAN_SEQ
	RxFull     atomic.Uint64 // CAN_RX_FULL
	NAs        atomic.Uint64 // CAN_N_AS
	NAr        atomic.Uint64 // CAN_N_AR
	NBs        atomic.Uint64 // CAN_N_BS
	NCr        atomic.Uint64 // CAN_N_CR
	FCAbort    atomic.Uint64 // CAN_FC_ABORT
	RxOverrun  atomic.Uint64 // CAN_RX_OVERRUN
	Passive    atomic.Uint64 // CAN_PASSIVE
	BusOff     atomic.Uint64 // CAN_BUS_OFF
}

// Load returns the counters now, as the engine counts them.
func (s *Stats) Load() isotp.Counters {
	return isotp.Counters{BadFrame: s.BadFrame.Load(), Unexpected: s.Unexpected.Load(), Seq: s.Seq.Load(), RxFull: s.RxFull.Load(),
		NAs: s.NAs.Load(), NAr: s.NAr.Load(), NBs: s.NBs.Load(), NCr: s.NCr.Load(), FCAbort: s.FCAbort.Load(),
		RxOverrun: s.RxOverrun.Load(), Passive: s.Passive.Load(), BusOff: s.BusOff.Load()}
}

// store copies the engine's counters in.
func (s *Stats) store(c isotp.Counters) {
	s.BadFrame.Store(c.BadFrame)
	s.Unexpected.Store(c.Unexpected)
	s.Seq.Store(c.Seq)
	s.RxFull.Store(c.RxFull)
	s.NAs.Store(c.NAs)
	s.NAr.Store(c.NAr)
	s.NBs.Store(c.NBs)
	s.NCr.Store(c.NCr)
	s.FCAbort.Store(c.FCAbort)
	s.RxOverrun.Store(c.RxOverrun)
	s.Passive.Store(c.Passive)
	s.BusOff.Store(c.BusOff)
}

// NoteKind is the kind of one [Note] that the binding tells the application.
type NoteKind uint8

// The notes that the binding gives (spec.md 4.8: "tells the application").
const (
	// NoteUp: the transport is up (a new session follows).
	NoteUp NoteKind = iota + 1
	// NoteDown: the transport is down: bus-off or stopped.
	NoteDown
	// NotePassive: the port went error passive; the transport stays up.
	NotePassive
	// NoteOverrun: the port lost frames; Count says how many when it knows.
	NoteOverrun
	// NoteRecover: the binding asked the port to leave bus-off.
	NoteRecover
)

// Note is one thing the binding tells the application.
type Note struct {
	Kind  NoteKind
	Count uint32 // NoteOverrun
}
