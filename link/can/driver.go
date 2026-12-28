package can

import (
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can/isotp"
)

// ErrUnitTooLarge is returned for a unit of 0 bytes or above the unit size.
var ErrUnitTooLarge = fmt.Errorf("link/can: a unit of 0 bytes or above the unit size: %w", link.ErrInvalidArgument)

// ErrBusy is returned by [Driver.Offer] while a unit is on its way.
var ErrBusy = isotp.ErrBusy

// ErrDown is returned by [Driver.Offer] while the transport is down.
var ErrDown = fmt.Errorf("link/can: the transport is down")

// NoticeKind is the kind of one [Notice] of a driver.
type NoticeKind uint8

// What a driver reports, in this order: Down, then Up, then units.
const (
	// NoticeUp: the transport is up; Size is the unit size U.
	NoticeUp NoticeKind = iota + 1
	// NoticeDown: the transport is down: bus-off or stopped.
	NoticeDown
	// NoticeUnit: a unit is complete: Unit, valid until [Driver.Pop].
	NoticeUnit
)

// Notice is what a driver has for Link: a transport up or down, or a complete unit.
type Notice struct {
	Kind NoticeKind
	Size int
	Unit []byte
}

// Driver joins one port to one engine (a sender and a receiver of package isotp) and
// has no goroutine and no clock: [Driver.Pass] is given the time. It is the pass of
// the C driver (tpp_can_drv_pass); [Transport] runs it on a goroutine, and a test
// steps it on a manual clock. A Driver is not safe for concurrent use.
type Driver struct {
	o         options
	port      Port
	tx        *isotp.Sender
	rx        *isotp.Receiver
	ctr       isotp.Counters
	txbuf     []byte
	queue     [][]byte // complete units wait here for Link, in order
	up        bool
	upNote    bool
	downNote  bool
	inflight  bool   // a frame is with the port
	curFC     bool   // ... and it is an FC
	seq       uint32 // the tag of that frame
	fcPending bool
	held      []byte // a frame of the unit that the port refused for room: offered again at each pass
	retryAt   uint64 // when the refused frame is offered again at the latest
	fc        [3]byte
	fcWait    bool
	fcAt      uint64
	busOff    bool
	backoff   uint64
	recoverAt uint64
	peerSeen  bool
	notes     []Note
}

// NewDriver makes the driver of a port: the options are checked as for [Connect] and
// a port without CapFD for a link with FD is link.ErrUnsupported. The transport is up
// at once unless the port is in bus-off or stopped.
func NewDriver(port Port, opts ...Option) (*Driver, error) {
	o, err := collect(opts)
	if err != nil {
		return nil, err
	}
	return newDriver(port, o)
}

func newDriver(port Port, o options) (*Driver, error) {
	if o.fd && port.Caps()&CapFD == 0 {
		return nil, fmt.Errorf("link/can: the port has no CAN FD: %w", link.ErrUnsupported)
	}
	d := &Driver{o: o, port: port, txbuf: make([]byte, o.unit), recoverAt: isotp.NoTime,
		backoff: uint64(o.minWait.Milliseconds())}
	var err error
	if d.tx, err = isotp.NewSender(o.fd, o.txdl, &d.ctr); err != nil {
		return nil, err
	}
	if d.rx, err = isotp.NewReceiver(o.maxPacket, o.bs, o.stmin, &d.ctr); err != nil {
		return nil, err
	}
	d.fcAt, d.retryAt = isotp.NoTime, isotp.NoTime
	if st := port.State(); st == BusOff || st == Stopped {
		d.busOff = st == BusOff
		d.recoverAt = o.clock.Now() + d.backoff*b2u(d.busOff && port.Caps()&CapAutoRecover == 0)
	} else {
		d.up, d.upNote = true, true
	}
	return d, nil
}

func b2u(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

// Counters are the counters of the engine now.
func (d *Driver) Counters() isotp.Counters { return d.ctr }

// Up reports whether the transport is up.
func (d *Driver) Up() bool { return d.up }

// Idle reports whether no unit is on its way, so that [Driver.Offer] would take one.
func (d *Driver) Idle() bool { return d.tx.Idle() }

// UnitSize is U.
func (d *Driver) UnitSize() int { return d.o.unit }

// Notes takes the events for the application (passive, overrun, recovery) since the last call.
func (d *Driver) Notes() []Note {
	n := d.notes
	d.notes = nil
	return n
}

// Offer gives the engine one unit of 1 to U bytes to send; the bytes are copied. It is ErrBusy while
// a unit is on its way, ErrDown while the transport is down, and ErrUnitTooLarge for a bad length.
func (d *Driver) Offer(unit []byte) error {
	switch {
	case len(unit) == 0 || len(unit) > d.o.unit:
		return ErrUnitTooLarge
	case !d.up:
		return ErrDown
	case !d.tx.Idle():
		return ErrBusy
	}
	n := copy(d.txbuf, unit)
	return d.tx.Start(d.txbuf[:n])
}

// Peek returns what the driver has for Link, without taking it: Down first, then Up, then a unit.
func (d *Driver) Peek() (Notice, bool) {
	switch {
	case d.downNote:
		return Notice{Kind: NoticeDown}, true
	case d.upNote && d.up:
		return Notice{Kind: NoticeUp, Size: d.o.unit}, true
	case len(d.queue) > 0 && d.up:
		return Notice{Kind: NoticeUnit, Unit: d.queue[0]}, true
	}
	return Notice{}, false
}

// Pop takes the notice that Peek gave. A unit is still in the driver, and so counts against room, until Pop.
func (d *Driver) Pop() {
	switch n, _ := d.Peek(); n.Kind {
	case NoticeDown:
		d.downNote = false
	case NoticeUp:
		d.upNote = false
	case NoticeUnit:
		d.queue = d.queue[1:]
	}
}
