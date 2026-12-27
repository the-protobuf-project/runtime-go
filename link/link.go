package link

import (
	"context"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// State is the state of the session. It is the type of the core.
type State = core.State

// The states of a session (spec.md section 8.1).
const (
	StateClosed      = core.StateClosed
	StateHello       = core.StateHello
	StateEstablished = core.StateEstablished
	StateOpen        = core.StateOpen
)

// Info is what the link knows about the peer: agreed ids, codecs, sizes, window.
type Info = core.PeerInfo

// Topic names one topic: a publish with an id on a channel (spec.md section 7.2).
// The id is the position in the table of the link plus 31, 32 and above.
type Topic struct {
	ID           int  // 32..12287
	Channel      int  // 1..Channels-1
	Acknowledged bool // publish with ACKREQ: at most once, exactly once if it returns nil
}

// Method names one method: a call with an id on a channel.
type Method struct {
	ID       int           // 32..12287
	Channel  int           // 1..Channels-1; a stream should have a channel of its own
	Deadline time.Duration // the default deadline of a call whose context has none; 0 = Config.Deadline
}

// Message is a publish that arrived on a subscribed topic.
type Message struct {
	Channel, ID  int
	Acknowledged bool
	Payload
}

// Link is the contract type: what every transport returns from Connect and Use,
// so that changing the transport changes one line. It is safe for concurrent
// use by any number of goroutines. The typed functions of this package (Publish,
// Subscribe, Call, Serve and the stream calls) are the usual way to use it.
type Link interface {
	// Publish encodes value with the codec of the session and sends it. It waits
	// for a free slot, and for the final ACK when t.Acknowledged. It returns
	// [ErrNotOpen] before the session is OPEN; use WaitOpen first.
	Publish(ctx context.Context, t Topic, value any) error
	// Subscribe returns a channel of the publishes of t, closed when ctx ends.
	// Link has no subscribe message in v1: the subscription is local, and a
	// publish with no subscriber is answered NO_HANDLER. A full channel answers
	// BUSY, so the publisher sends it again. Each call gets a channel of its own
	// and every subscriber of a topic gets every message, as the collectors of the
	// Kotlin layer do (the C and C++ layers keep one handler for each topic). An
	// acknowledged message goes to all subscribers or to none: one that is full
	// answers BUSY for everybody, so the slowest delays it for all and none loses
	// it or gets it twice (one that never reads ends the publish with RESOURCE_EXHAUSTED
	// after nine tries). A best-effort message is lost only by a full subscriber.
	Subscribe(ctx context.Context, t Topic) (<-chan Message, error)
	// Call sends a request and waits for the reply, decoded into response. The
	// deadline of ctx, else m.Deadline, is the deadline_ms of the REQUEST;
	// canceling ctx sends a CANCEL. A non-OK status is a [*StatusError].
	Call(ctx context.Context, m Method, request, response any) error
	// Serve installs the handler of m and returns the function that removes it.
	// A second Serve of an id is [ErrInvalidArgument].
	Serve(m Method, h Handler) (stop func(), err error)
	// OpenStream starts a streaming call (spec.md section 7.7); request is the
	// payload of the REQUEST, nil when the caller streams requests.
	OpenStream(ctx context.Context, m Method, request any) (*Stream, error)
	// ServeStream installs the handler of a streaming method.
	ServeStream(m Method, h StreamHandler) (stop func(), err error)
	// State returns the state of the session now.
	State() State
	// WaitOpen waits until the state is OPEN, or ctx ends, or the link closes.
	WaitOpen(ctx context.Context) error
	// Events returns the stream of events; 64 are kept for a slow reader and the
	// oldest are dropped, so read State for facts and Events for notices.
	Events() <-chan Event
	// Info returns what the link knows about the peer.
	Info() Info
	// Counters returns a snapshot of the 35 local counters of spec.md section 3.6.
	Counters() Counters
	// Close sends a CLOSE, ends every call and subscription with [ErrClosed] or
	// UNAVAILABLE, stops every goroutine of the link and closes the transport if
	// Connect opened it. It is safe to call twice.
	Close() error
}
