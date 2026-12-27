package transport

import (
	"context"
	"errors"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// Facts are the facts a transport states about itself. They are promises: claim
// less when unsure, because a corrupt unit that reaches the decoder after a
// claimed integrity is not caught.
type Facts = core.Facts

// Bits is a set of facts, used to require some of them of a transport. The
// values are those of TPP_LINK_T_* in the C contract.
type Bits uint8

// The facts as bits. Only Ordered and Reliable can be required of a
// transport; Boundaries and Integrity are never refused for being absent,
// because Link adds framing and the checksum.
const (
	Boundaries Bits = 1 << iota
	Integrity
	Ordered
	Reliable
)

// BitsOf returns the facts that f states, as a set.
func BitsOf(f Facts) Bits { return 0 }

// EventKind is the kind of one [Event].
type EventKind uint8

// The events of a transport. A unit is delivered only between an Up and the
// next Down; the unit size of an Up or a UnitSize holds for every unit sent
// after it.
const (
	// Up: the transport is connected; Size is the unit size now.
	Up EventKind = iota + 1
	// UnitSize: the unit size changed; Size is the new one.
	UnitSize
	// Received: Data is one unit (boundaries) or a chunk of the stream.
	Received
	// Down: the transport is disconnected; Err says why, if it knows.
	Down
)

// Event is one thing that happened to a transport.
type Event struct {
	Kind EventKind
	Size int    // Up, UnitSize
	Data []byte // Received; the transport does not touch it after sending the event
	Err  error  // Down
}

// Transport is everything under Link. Events is the one ordered stream of
// Up, UnitSize, Received and Down; the transport closes it when it is closed.
// Send blocks until the stack has taken the unit and returns early when the
// connection ended meanwhile (the Down event tells Link); an error from Send
// is a fault of the transport and ends the session. A transport that sets
// Reliable keeps a unit its stack refuses and sends it first (spec.md 4.1).
type Transport interface {
	// Facts returns the facts of the binding with the unit size at the start.
	Facts() Facts
	// Events returns the ordered stream of events; the same channel every call.
	Events() <-chan Event
	// Send hands over one unit, already framed, with its CRC trailer if any.
	Send(ctx context.Context, unit []byte) error
	// Close closes the transport and its Events channel. It is safe to call twice.
	Close() error
}

// ErrNotImplemented marks a function of the skeleton that has no body yet.
var ErrNotImplemented = errors.New("link/transport: not implemented")

// MissingError says which required facts a transport lacks.
type MissingError struct{ Missing Bits }

// Unwrap makes errors.Is(err, core.ErrUnsupported) true: a required fact that
// the transport lacks is refused by name, never ignored or downgraded.
func (e *MissingError) Unwrap() error { return core.ErrUnsupported }

// Error names the missing facts.
func (e *MissingError) Error() string {
	return fmt.Sprintf("link: transport lacks facts %#x", uint8(e.Missing))
}

// Check refuses by name what the caller requires and the transport lacks. It
// returns a [*MissingError] that wraps [core.ErrUnsupported], or nil.
func Check(f Facts, require Bits) error { return nil }
