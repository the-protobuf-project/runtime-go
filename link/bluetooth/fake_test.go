package bluetooth

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

var errGone = errors.New("fake: gone")

// fake is a client in memory. Its writes are the notifications of its peer, so two fakes are both ends of a connection.
type fake struct {
	in     chan []byte // the notifications of this client
	peer   *fake
	mtu    atomic.Int64
	refuse error // Subscribe fails with it
	mu     sync.RWMutex
	gone   bool
	subCtx context.Context
	closed atomic.Int64
}

func pair(mtu int) (a, b *fake) {
	a, b = &fake{in: make(chan []byte, 8)}, &fake{in: make(chan []byte, 8)}
	a.peer, b.peer = b, a
	a.mtu.Store(int64(mtu))
	b.mtu.Store(int64(mtu))
	return a, b
}

func (f *fake) Subscribe(ctx context.Context) (<-chan []byte, error) {
	f.subCtx = ctx
	return f.in, f.refuse
}

func (f *fake) Write(ctx context.Context, p []byte) error {
	f.peer.mu.RLock()
	defer f.peer.mu.RUnlock()
	if f.peer.gone {
		return errGone
	}
	select {
	case f.peer.in <- append([]byte(nil), p...):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *fake) MTU() int { return int(f.mtu.Load()) }

func (f *fake) Close() error { f.closed.Add(1); return nil }

// drop ends the notifications of this client, as a disconnect does.
func (f *fake) drop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gone = true
	close(f.in)
}

func open(t *testing.T, c Client, opts ...Option) *conn {
	t.Helper()
	o, err := collect(opts)
	if err != nil {
		t.Fatal(err)
	}
	tr := newConn(c, o, false)
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func next(t *testing.T, tr transport.Transport, kind transport.EventKind) transport.Event {
	t.Helper()
	select {
	case ev, ok := <-tr.Events():
		if !ok || ev.Kind != kind {
			t.Fatalf("got %+v (open %t), want kind %d", ev, ok, kind)
		}
		return ev
	case <-time.After(5 * time.Second):
		t.Fatal("no event within five seconds")
	}
	return transport.Event{}
}
