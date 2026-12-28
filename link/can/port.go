package can

import "errors"

// Frame is one CAN data frame as a port gives it and takes it. Remote, error and
// overload frames are the port's business and never reach the binding.
type Frame struct {
	ID   uint32 // 11 or 29 bits, as Ext says
	Ext  bool   // 29-bit identifier (IDE)
	FD   bool   // CAN FD format (FDF)
	BRS  bool   // bit rate switch; only with FD
	Data []byte // 0 to 8 bytes; with FD also 12, 16, 20, 24, 32, 48 or 64
}

// State is the state of the controller (spec.md 4.8, "Transport up, down").
type State uint8

// The four states of a port.
const (
	// Stopped: the application or the platform stopped the controller; it takes no part in the bus.
	Stopped State = iota
	// ErrorActive: below 128 error counts, a warning level included.
	ErrorActive
	// ErrorPassive: 128 and above. The node still sends and receives.
	ErrorPassive
	// BusOff: 256 and above; the controller takes no part in the bus.
	BusOff
)

// String names the state.
func (s State) String() string {
	return [...]string{"stopped", "error-active", "error-passive", "bus-off"}[min(s, BusOff)]
}

// EventKind is the kind of one [Event].
type EventKind uint8

// The events of a port, in the order they happened.
const (
	// EvFrame: a frame was received: Frame.
	EvFrame EventKind = iota + 1
	// EvSent: the frame written with Tag is on the bus (OK), or was dropped by Abort (not OK).
	EvSent
	// EvState: the state changed: State is the new one.
	EvState
	// EvOverrun: frames were lost before the application saw them: Count (0: not known).
	EvOverrun
)

// Event is one thing that happened to a port.
type Event struct {
	Kind  EventKind
	Tag   uint32 // EvSent
	OK    bool   // EvSent
	Frame Frame  // EvFrame
	State State  // EvState
	Count uint32 // EvOverrun
}

// Caps are what a port can do beyond the basics.
type Caps uint8

// The capabilities of a port.
const (
	// CapFD: the port takes and gives FD frames.
	CapFD Caps = 1 << iota
	// CapFIFO: frames of one identifier leave in the order they were written, so the engine may write more than one.
	CapFIFO
	// CapAutoRecover: the controller leaves bus-off by itself; Recover is not needed.
	CapAutoRecover
)

// The errors of a port.
var (
	// ErrQueueFull is returned by Write when the port's queue has no room (WOULD_BLOCK).
	ErrQueueFull = errors.New("link/can: the port's queue is full")
	// ErrBusOff is returned by Write while the controller is in bus-off or stopped.
	ErrBusOff = errors.New("link/can: the controller is in bus-off or stopped")
	// ErrBadState is returned by Recover when the port is not in bus-off.
	ErrBadState = errors.New("link/can: not in bus-off")
	// ErrPortClosed is returned by a port after Close.
	ErrPortClosed = errors.New("link/can: the port is closed")
)

// Port is a CAN controller, a SocketCAN socket, an adapter or a simulated node: the
// frame port under the binding (api.md section 7.4). It never blocks and never
// calls into Link. A port that cannot say when a frame is on the bus (no EvSent) is
// refused: N_As needs it. When its queue of events is full a port drops the new
// frame and later reports one EvOverrun: nothing is lost without a word. A port
// serves one link.
type Port interface {
	// Caps says what the port can do.
	Caps() Caps
	// State is the state of the controller now.
	State() State
	// Write queues a copy of the frame; tag comes back in the EvSent of the frame.
	// ErrQueueFull, ErrBusOff, or link.ErrUnsupported for a format the port lacks.
	Write(f Frame, tag uint32) error
	// Next gives the next event, in the order they happened; false when there is none now.
	Next() (Event, bool)
	// Notify has one token in it, or soon will, when Next may have an event.
	Notify() <-chan struct{}
	// Abort drops the frames not yet on the bus, each reporting EvSent with OK false; it
	// returns how many it dropped (best effort: a frame already with the hardware may still go out).
	Abort() int
	// Recover asks the controller to leave bus-off now; ErrBadState when it is not in bus-off.
	Recover() error
	// Close releases what the port opened; it is safe to call twice.
	Close() error
}
