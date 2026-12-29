package bluetooth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/soak"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

var bg = context.Background()

func soakPair(t *testing.T, a, b link.Link) {
	t.Helper()
	ctx, cancel := context.WithTimeout(bg, 90*time.Second)
	defer cancel()
	for _, l := range []link.Link{a, b} {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatalf("the session did not open: %v", err)
		}
	}
	t.Logf("soak: %s", soak.Run(ctx, t, a, b, soak.Small()))
}

func TestLinksOverBorrowedClients(t *testing.T) {
	for name, opts := range map[string][]Option{"plain": nil, "completion reports": {WithCompletionReports()}, "unit 20": {WithMaxUnit(20)}} {
		t.Run(name, func(t *testing.T) {
			ca, cb := pair(185)
			a, err := Use(ca, soak.Config(), opts...)
			if err != nil {
				t.Fatal(err)
			}
			b, err := Use(cb, soak.Config(), opts...)
			if err != nil {
				t.Fatal(err)
			}
			soakPair(t, a, b)
			if err := errors.Join(a.Close(), b.Close()); err != nil {
				t.Fatal(err)
			}
			if ca.closed.Load() != 0 || cb.closed.Load() != 0 {
				t.Error("Use disconnected a client it borrowed")
			}
			if ca.subCtx.Err() == nil {
				t.Error("the subscription outlives the link")
			}
		})
	}
}

func TestConnectDialsAndOwnsTheClient(t *testing.T) {
	ca, cb := pair(244)
	var target string
	a, err := Connect(bg, "thermo-1", soak.Config(), WithDialer(func(_ context.Context, s string) (Client, error) { target = s; return ca, nil }))
	if err != nil {
		t.Fatal(err)
	}
	b, err := Use(cb, soak.Config())
	if err != nil {
		t.Fatal(err)
	}
	soakPair(t, a, b)
	if err := errors.Join(a.Close(), a.Close(), b.Close()); err != nil {
		t.Fatal(err)
	}
	if target != "thermo-1" || ca.closed.Load() != 1 {
		t.Errorf("target %q, disconnected %d times", target, ca.closed.Load())
	}
}

func TestWhatIsRefused(t *testing.T) {
	c, _ := pair(100)
	cfg, boom := link.NewConfig(), errors.New("no radio")
	dial := WithDialer(func(context.Context, string) (Client, error) { return nil, boom })
	none := WithDialer(func(context.Context, string) (Client, error) { return nil, nil })
	ended, cancel := context.WithCancel(bg)
	cancel()
	try := func(ctx context.Context, o ...Option) error { _, err := Connect(ctx, "x", cfg, o...); return err }
	use := func(c Client, o ...Option) error { _, err := Use(c, cfg, o...); return err }
	for name, x := range map[string]struct{ got, want error }{
		"no dialer":        {try(bg), ErrNoDialer},
		"no dialer, class": {try(bg), link.ErrUnsupported},
		"dialer failed":    {try(bg, dial), boom},
		"dialer gave none": {try(bg, none), link.ErrInvalidArgument},
		"context ended":    {try(ended, dial), context.Canceled},
		"no client":        {use(nil), link.ErrInvalidArgument},
		"unit 19":          {use(c, WithMaxUnit(19)), link.ErrInvalidArgument},
		"unit 515":         {use(c, WithMaxUnit(515)), link.ErrInvalidArgument},
		"reliable":         {use(c, WithRequire(transport.Reliable)), link.ErrUnsupported},
	} {
		if !errors.Is(x.got, x.want) {
			t.Errorf("%s: %v, want %v", name, x.got, x.want)
		}
	}
}

func TestTheUnitSizeFollowsTheConnection(t *testing.T) {
	c, peer := pair(5) // a client that states less than the least
	tr := open(t, c, WithMaxUnit(200))
	if ev := next(t, tr, transport.Up); ev.Size != MinUnit {
		t.Fatalf("up with %d", ev.Size)
	}
	c.mtu.Store(512)
	if err := tr.Send(bg, make([]byte, 200)); err != nil {
		t.Fatal(err)
	}
	if ev := next(t, tr, transport.UnitSize); ev.Size != 200 {
		t.Fatalf("size %d, want the cap of 200", ev.Size)
	}
	if got := len(<-peer.in); got != 200 {
		t.Fatalf("the peer got %d bytes", got)
	}
	c.mtu.Store(100)
	if err := tr.Send(bg, make([]byte, 101)); !errors.Is(err, ErrUnitTooLarge) {
		t.Fatalf("a unit above the size: %v", err)
	}
	if ev := next(t, tr, transport.UnitSize); ev.Size != 100 {
		t.Fatalf("size %d", ev.Size)
	}
}

func TestADisconnectIsDownAfterTheLastPacket(t *testing.T) {
	c, _ := pair(100)
	tr := open(t, c)
	next(t, tr, transport.Up)
	c.in <- []byte("last")
	c.drop()
	if ev := next(t, tr, transport.Received); string(ev.Data) != "last" {
		t.Fatalf("got %q", ev.Data)
	}
	if ev := next(t, tr, transport.Down); !errors.Is(ev.Err, ErrDisconnected) {
		t.Fatalf("down with %v", ev.Err)
	}
	if err := tr.Send(bg, []byte("late")); err != nil {
		t.Errorf("a unit after the disconnect is dropped, not an error: %v", err)
	}
	_ = tr.Close()
	if _, ok := <-tr.Events(); ok {
		t.Error("an event after Close")
	}
	if err := tr.Send(bg, []byte("x")); !errors.Is(err, link.ErrClosed) {
		t.Errorf("Send after Close: %v", err)
	}
}

func TestARefusedSubscriptionIsDownWithItsReason(t *testing.T) {
	c, _ := pair(100)
	c.refuse = errors.New("not encrypted")
	if ev := next(t, open(t, c), transport.Down); !errors.Is(ev.Err, c.refuse) {
		t.Fatalf("down with %v", ev.Err)
	}
}

func TestCloseEndsAWriteThatWaits(t *testing.T) {
	c, _ := pair(100)
	tr := open(t, c)
	next(t, tr, transport.Up)
	for range cap(c.peer.in) {
		if err := tr.Send(bg, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	res := make(chan error, 1)
	go func() { res <- tr.Send(bg, []byte("waits")) }()
	time.Sleep(20 * time.Millisecond)
	_ = tr.Close()
	select {
	case err := <-res:
		if err == nil {
			t.Error("a write that the stack never took reported success")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not end the write")
	}
}
