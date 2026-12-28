package link

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// link is the implementation of [Link]: one owner goroutine over one core, and a
// writer goroutine that hands units to the transport. Only the owner calls the
// core and reads or writes the fields under "owner only"; every other goroutine
// posts a function to cmds, or reads the published snapshot.
type link struct {
	cfg    Config
	tr     transport.Transport
	own    Ownership
	c      *core.Core
	codecs map[uint8]Codec
	now    func() uint64
	nonce  core.NonceSource
	window int // the stream window of this side, 0 when streaming is off

	cmds     chan func()
	quit     chan struct{} // closed when Close starts
	stopped  chan struct{} // closed when the owner has ended
	closed   chan struct{} // closed when Close has finished
	started  atomic.Bool   // Close has started
	ctx      context.Context
	cancel   context.CancelCauseFunc
	out      chan sendUnit // the unit for the writer, at most one
	epoch    context.Context
	stopEp   context.CancelFunc // ends epoch when the transport goes down
	sent     chan error         // the result of the writer for that unit
	closeErr error              // the result of Close, valid once closed is closed
	wg       sync.WaitGroup
	hwg      sync.WaitGroup // handler goroutines
	gids     gidSet
	reg      registry
	pub      published
	evs      chan Event

	owner
}

// owner is the state that only the owner goroutine touches.
type owner struct {
	buf     []byte
	busy    bool // the writer holds a unit
	up      bool // the transport is up
	unit    int  // the unit size the core knows
	closing bool
	waiting []*op           // sends that wait for a slot, credit or OPEN, oldest first
	calls   map[int]*op     // accepted calls by call id
	acks    map[int]*op     // acknowledged publishes by channel
	streams map[int]*Stream // streams of calls this side issued
	served  map[int]*servedCall
	canSend bool
	lost    bool
	opened  bool
}

var _ Link = (*link)(nil)
var _ core.Listener = (*link)(nil)

func newLink(tr transport.Transport, cfg Config, own Ownership) (*link, error) {
	if tr == nil {
		return nil, fmt.Errorf("%w: no transport", ErrInvalidArgument)
	}
	r, err := cfg.resolved()
	if err != nil {
		return nil, err
	}
	l := &link{cfg: r, tr: tr, own: own, nonce: r.Nonce, now: r.Clock,
		codecs: map[uint8]Codec{}, cmds: make(chan func()), quit: make(chan struct{}),
		stopped: make(chan struct{}), closed: make(chan struct{}),
		out: make(chan sendUnit, 1), sent: make(chan error, 1), evs: make(chan Event, 64)}
	for _, k := range r.Codecs {
		l.codecs[k.ID()] = k
	}
	cc := l.tracedCore(r.coreConfig())
	l.window = cc.StreamWindow
	facts := tr.Facts()
	if l.c, err = core.New(cc, facts, r.Nonce, l); err != nil {
		return nil, err
	}
	l.unit = facts.MTU
	l.ctx, l.cancel = context.WithCancelCause(context.Background())
	l.calls, l.acks = map[int]*op{}, map[int]*op{}
	l.streams, l.served = map[int]*Stream{}, map[int]*servedCall{}
	l.reg.init()
	l.pub.init()
	l.publish()
	return l, nil
}

// post runs f on the owner, or returns [ErrClosed] when the link is closing.
func (l *link) post(f func()) error {
	select {
	case l.cmds <- f:
		return nil
	case <-l.quit:
		return ErrClosed
	}
}

// usable returns [ErrClosed] once Close has started.
func (l *link) usable() error {
	select {
	case <-l.quit:
		return ErrClosed
	default:
		return nil
	}
}
