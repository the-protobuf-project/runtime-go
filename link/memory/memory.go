package memory

import (
	"context"
	"errors"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// ErrNotImplemented marks a function of the skeleton that has no body yet.
var ErrNotImplemented = errors.New("link/memory: not implemented")

// Impairment says how a wire spoils the units it carries. Each probability is
// per unit, 0..1; Seed makes a run replayable.
type Impairment struct {
	Drop, Repeat, Reorder, Delay, Corrupt float64
	Seed                                  uint64
}

// Mild returns the mild profile of the soak of the C runtime, for the seed.
func Mild(seed uint64) Impairment { return Impairment{Seed: seed} }

// WireOption configures [NewWire].
type WireOption func(*Wire)

// WithFacts sets the facts the wire states; the default is boundaries, integrity,
// ordered and reliable with a unit size of 244.
func WithFacts(f transport.Facts) WireOption { return func(*Wire) {} }

// WithImpairment makes the wire spoil what it carries. A bad wire states
// neither integrity nor reliable.
func WithImpairment(i Impairment) WireOption { return func(*Wire) {} }

// Wire is two connected ends.
type Wire struct{}

// End is one end of a [Wire]; it is the target of Connect and Use.
type End struct{}

// NewWire returns a wire with two ends.
func NewWire(opts ...WireOption) *Wire { return &Wire{} }

// A returns the first end.
func (w *Wire) A() *End { return &End{} }

// B returns the second end.
func (w *Wire) B() *End { return &End{} }

// Option configures Connect and Use.
type Option func(*options)

type options struct{ require transport.Bits }

// WithRequire names the facts the caller requires (Ordered, Reliable); a wire
// that lacks one is refused with [transport.MissingError].
func WithRequire(b transport.Bits) Option { return func(o *options) { o.require = b } }

// Connect takes the end over: closing the link closes it.
func Connect(ctx context.Context, end *End, cfg link.Config, opts ...Option) (link.Link, error) {
	return nil, ErrNotImplemented
}

// Use borrows the end: closing the link leaves it as it was.
func Use(end *End, cfg link.Config, opts ...Option) (link.Link, error) {
	return nil, ErrNotImplemented
}
