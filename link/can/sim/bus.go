package sim

import (
	"math/rand"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link/can"
)

// Bus is one CAN bus with its nodes.
type Bus struct {
	mu        sync.Mutex
	rate      int
	dataRate  int
	immediate bool
	stuffing  bool
	nodes     []*Node
	nowUs     uint64 // the time of the last Run, in microseconds
	freeUs    uint64 // the bus is idle from here
	cur       *flight
	busyUs    uint64
	faults    faults
	record    bool
	frames    []Logged
}

// flight is the frame on the bus.
type flight struct {
	n              *Node
	f              can.Frame
	startUs, endUs uint64
}

// Logged is a frame that crossed the bus, for the tests that look at it.
type Logged struct {
	AtUs  uint64
	From  int
	Frame can.Frame
}

// BusOption configures [NewBus].
type BusOption func(*Bus)

// WithDataRate sets the bit rate of the data phase of an FD frame with BRS; the default is 2 Mbit/s.
func WithDataRate(r int) BusOption { return func(b *Bus) { b.dataRate = r } }

// WithImmediate puts the bus in immediate mode: a frame is delivered when it is written and no time passes.
func WithImmediate() BusOption { return func(b *Bus) { b.immediate = true } }

// WithStuffing counts the worst case of stuff bits in a classic frame.
func WithStuffing() BusOption { return func(b *Bus) { b.stuffing = true } }

// WithRecording keeps every frame that crosses the bus: see [Bus.Frames].
func WithRecording() BusOption { return func(b *Bus) { b.record = true } }

// NewBus makes a bus at rate bit/s (the nominal rate; 500000 is usual).
func NewBus(rate int, opts ...BusOption) *Bus {
	b := &Bus{rate: rate, dataRate: 2_000_000}
	b.faults.rng = rand.New(rand.NewSource(1))
	for _, f := range opts {
		f(b)
	}
	return b
}

// BusyUs is the time the bus carried frames, in microseconds (error frames and retries included).
func (b *Bus) BusyUs() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.busyUs
}

// Frames returns the frames that crossed the bus (with [WithRecording]), in order.
func (b *Bus) Frames() []Logged {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]Logged(nil), b.frames...)
}

// wins reports whether a beats b in arbitration: the lower identifier wins; an 11-bit
// identifier beats a 29-bit one with the same base of 11 bits.
func wins(a, b can.Frame) bool {
	ba, bb := a.ID, b.ID
	if a.Ext {
		ba >>= 18
	}
	if b.Ext {
		bb >>= 18
	}
	if ba != bb {
		return ba < bb
	}
	if a.Ext != b.Ext {
		return !a.Ext
	}
	return a.ID < b.ID
}

// same reports whether two frames have one identifier in one format.
func same(a, b can.Frame) bool { return a.ID == b.ID && a.Ext == b.Ext }
