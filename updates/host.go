package updates

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

// Host updates the device at the other end of one link. Its calls are safe for
// concurrent use; one [Host.Run] goes on at a time.
type Host struct {
	l       link.Link
	table   Table
	record  func(Attempt)
	now     func() time.Time
	owned   bool
	running sync.Mutex
}

// ErrRunning is a second Run on a host while the first goes on.
var ErrRunning = errors.New("updates: a run goes on already")

// Option changes one setting of a Host.
type Option func(*Host)

// WithTable gives the table of a product whose own service shares the link.
func WithTable(t Table) Option { return func(h *Host) { h.table = t } }

// WithRecorder gives the function that gets the record of an attempt at each
// change: store it, and an attempt can be followed and taken up again after a
// restart of this program. It is called on the goroutine of Run, which waits for it.
func WithRecorder(f func(Attempt)) Option { return func(h *Host) { h.record = f } }

// WithClock gives the clock of the times in a record; the default is time.Now.
func WithClock(now func() time.Time) Option { return func(h *Host) { h.now = now } }

// Use returns a host over l, which it borrows: Close leaves l open. Make l with
// [Config], or with the table of the product and [WithTable].
func Use(l link.Link, opts ...Option) (*Host, error) {
	if l == nil {
		return nil, link.ErrInvalidArgument
	}
	h := &Host{l: l, table: DefaultTable(), record: func(Attempt) {}, now: time.Now}
	for _, o := range opts {
		o(h)
	}
	if h.record == nil || h.now == nil {
		return nil, link.ErrInvalidArgument
	}
	return h, nil
}

// Connect calls dial with the configuration of the updates service and returns a
// host that owns the link: Close closes it.
//
//	h, err := updates.Connect(ctx, func(ctx context.Context, cfg link.Config) (link.Link, error) {
//		return udp.Connect(ctx, "192.0.2.7:4000", cfg)
//	})
func Connect(ctx context.Context, dial func(context.Context, link.Config) (link.Link, error), opts ...Option) (*Host, error) {
	l, err := dial(ctx, Config(link.NewConfig()))
	if err != nil {
		return nil, err
	}
	h, err := Use(l, opts...)
	if err != nil {
		_ = l.Close()
		return nil, err
	}
	h.owned = true
	return h, nil
}

// Close closes the link when Connect opened it. An attempt on the device stays as it is.
func (h *Host) Close() error {
	if h.owned {
		return h.l.Close()
	}
	return nil
}
