package can

import (
	"fmt"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can/isotp"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// DefaultUnit is the unit size U when none is given: a packet of 240 bytes and its trailer.
const DefaultUnit = 244

// DefaultHandOver is H when none is given: 4 complete units wait for Link. Spec.md 4.8 says 1 for a binding in
// which Link takes each complete unit before the binding handles the next frame, and 4 for any other, such as
// this one, which hands units over by a channel that Link reads on its own goroutine.
const DefaultHandOver = 4

// Option configures Connect, Use, [NewTransport] and [NewDriver]. A setting out of
// its range (spec.md 4.8) is refused with [link.ErrInvalidArgument] before anything is opened.
type Option func(*options)

type options struct {
	tx, rx    uint32
	ext       bool
	haveIDs   bool
	fixed     *[4]int // own, peer, p, q
	fd, brs   bool
	txdl      int
	unit      int
	maxPacket int
	bs, stmin int
	handOver  int
	minWait   time.Duration
	maxWait   time.Duration
	clock     Clock
	stats     *Stats
	onNote    func(Note)
	require   transport.Bits
	bitRate   int
}

// WithIDs sets the identifier this node sends on and the one it receives (explicit form,
// 11 bits; add [WithExtended] for 29 bits). They must differ.
func WithIDs(tx, rx uint32) Option { return func(o *options) { o.tx, o.rx, o.haveIDs = tx, rx, true } }

// WithExtended makes the explicit identifiers 29-bit (IDE 1).
func WithExtended() Option { return func(o *options) { o.ext = true } }

// WithFixed sets the fixed 29-bit form: this node's address, the peer's (0 to 255, different),
// and the priority of this node's frames and of the peer's (0 to 7; 6 is the usual).
func WithFixed(own, peer, p, q int) Option {
	return func(o *options) { o.fixed = &[4]int{own, peer, p, q} }
}

// WithFD selects CAN FD frames, with the bit rate switch on or off; TX_DL is 64 unless [WithTXDL] says.
func WithFD(brs bool) Option { return func(o *options) { o.fd, o.brs = true, brs } }

// WithTXDL sets the frame data length of a first frame: 8 for classic CAN, 8, 12, 16, 20, 24, 32, 48 or 64 for FD.
func WithTXDL(n int) Option { return func(o *options) { o.txdl = n } }

// WithUnitSize sets U, 24 to 65535, the packet and its CRC trailer; the default is [DefaultUnit].
func WithUnitSize(u int) Option { return func(o *options) { o.unit = u } }

// WithMaxPacket sets the own max_packet, 20 to 65531: the largest packet this end accepts. Connect and
// Use take the one of the link configuration when it has one; the default is U - 4.
func WithMaxPacket(n int) Option { return func(o *options) { o.maxPacket = n } }

// WithBlockSize sets BS, 0 to 255, announced in every FC of this node as a receiver.
func WithBlockSize(bs int) Option { return func(o *options) { o.bs = bs } }

// WithSTmin sets STmin in whole milliseconds, 0 to 127, announced in every FC of this node as a receiver.
func WithSTmin(ms int) Option { return func(o *options) { o.stmin = ms } }

// WithHandOver sets H of spec.md 4.8: how many complete units wait for Link, 1 to 64 (default [DefaultHandOver], 4:
// this binding hands over by a channel; a value out of range is [link.ErrInvalidArgument]). A unit counts from when it is complete until Link has taken it from the
// events of the transport; one that completes when H wait is dropped (CAN_RX_FULL), and a first frame that finds H
// waiting is answered OVFLW, so that the sender's transfer ends and Link repairs the unit.
func WithHandOver(n int) Option { return func(o *options) { o.handOver = n } }

// WithRecovery sets the shortest and the longest wait before the binding asks a port to leave bus-off; the
// wait doubles from the shortest at each bus-off that follows with no frame of the peer between. 1 s and 60 s by default.
func WithRecovery(shortest, longest time.Duration) Option {
	return func(o *options) { o.minWait, o.maxWait = shortest, longest }
}

// WithClock sets the clock of the binding; the default is [RealClock].
func WithClock(c Clock) Option { return func(o *options) { o.clock = c } }

// WithStats gives the counters of spec.md 4.8 that the binding updates.
func WithStats(s *Stats) Option { return func(o *options) { o.stats = s } }

// WithOnNote sets a function that is told what happens on the bus (a [Note]). It runs on the goroutine of
// the binding and must not block.
func WithOnNote(f func(Note)) Option { return func(o *options) { o.onNote = f } }

// WithBitRate sets the nominal bit rate of the bus in bit/s for a port that sets it: the slcan adapter takes 10000,
// 20000, 50000, 100000, 125000, 250000, 500000 (the default), 800000 or 1000000. SocketCAN and the other ports leave the rate to the interface.
func WithBitRate(bps int) Option { return func(o *options) { o.bitRate = bps } }

// WithRequire names the facts the caller requires; this binding is neither Integrity nor Reliable.
func WithRequire(b transport.Bits) Option { return func(o *options) { o.require = b } }

// facts are the facts of the binding: whole units in order; the CRC trailer and the repair are Link's.
func facts(unit int) transport.Facts {
	return transport.Facts{MTU: unit, Boundaries: true, Ordered: true}
}

// collect applies the options, fills the defaults and checks every range of spec.md 4.8.
func collect(opts []Option) (options, error) {
	o := options{unit: DefaultUnit, handOver: DefaultHandOver, minWait: time.Second, maxWait: time.Minute}
	for _, f := range opts {
		f(&o)
	}
	if o.txdl == 0 {
		o.txdl = 8
		if o.fd {
			o.txdl = 64
		}
	}
	if err := o.check(); err != nil {
		return o, err
	}
	if o.maxPacket == 0 {
		o.maxPacket = isotp.MaxPacket(o.unit)
	}
	if o.clock == nil {
		o.clock = RealClock()
	}
	if o.stats == nil {
		o.stats = &Stats{}
	}
	return o, transport.Check(facts(o.unit), o.require)
}

// check resolves the fixed form into identifiers and refuses every setting out of its range.
func (o *options) check() error {
	if f := o.fixed; f != nil {
		if err := isotp.CheckPair(f[0], f[1], f[2], f[3]); err != nil {
			return err
		}
		o.tx, o.rx, o.ext, o.haveIDs = isotp.IDFixed(f[2], f[1], f[0]), isotp.IDFixed(f[3], f[0], f[1]), true, true
	}
	bits := 11
	if o.ext {
		bits = 29
	}
	bad := func(format string, a ...any) error {
		return fmt.Errorf("link/can: "+format+": %w", append(a, link.ErrInvalidArgument)...)
	}
	switch {
	case !o.haveIDs:
		return bad("no identifiers (WithIDs or WithFixed)")
	case o.brs && !o.fd:
		return bad("BRS without FD")
	case o.maxPacket != 0 && (o.maxPacket < 20 || o.maxPacket > isotp.MaxUnit-4):
		return bad("max_packet %d outside 20..65531", o.maxPacket)
	case o.handOver < 1 || o.handOver > 64:
		return bad("hand-over of %d units outside 1..64", o.handOver)
	case o.minWait < time.Second || o.maxWait < o.minWait:
		return bad("recovery waits %v and %v (at least 1 s, the longest not below the shortest)", o.minWait, o.maxWait)
	}
	for _, err := range []error{isotp.CheckExplicit(o.tx, o.rx, bits), isotp.CheckUnit(o.unit), isotp.CheckFC(o.bs, o.stmin), isotp.CheckTXDL(o.fd, o.txdl)} {
		if err != nil {
			return err
		}
	}
	return nil
}
