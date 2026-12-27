package link_test

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/link/transport"
	"github.com/the-protobuf-project/runtime-go/link/wire"
)

// bigItem is an item of 800 bytes on the wire: it is fragmented.
type bigItem struct {
	N   int
	Pad []byte
}

// dropFirstFragments loses the first fragment of the first n RITEM messages that
// the end sends (every send again of one RITEM counts), so that the continuation
// fragments find no slot and are answered BUSY, as on a lossy wire.
type dropFirstFragments struct {
	transport.Transport
	left atomic.Int32
}

func (d *dropFirstFragments) Send(ctx context.Context, unit []byte) error {
	p, why := wire.Parse(unit)
	if why == 0 && p.Type == wire.TypeData && p.Data.Frag && p.Data.Offset == 0 && p.Data.Kind == wire.KindRItem &&
		d.left.Add(-1) >= 0 {
		return nil
	}
	return d.Transport.Send(ctx, unit)
}

// A RITEM that the peer refuses BUSY nine times is lost (STREAM_FAILED, spec.md
// 6.6 and 7.7). The handler must not go on with a gap in the stream: it is
// cancelled, and the caller gets the status in the REPLY. It takes the 12.7 s of
// the eight resends, which the specification fixes.
func TestARitemRefusedBusyNineTimesEndsTheCallWithResourceExhausted(t *testing.T) {
	if testing.Short() {
		t.Skip("the eight resends of one message take 12.7 seconds")
	}
	checkLeaks(t) // registered first: it runs after the wire and the links are closed
	w := memory.NewWire()
	t.Cleanup(func() { w.Close() })
	drop := &dropFirstFragments{Transport: w.B()}
	drop.left.Store(9)
	conf := cfg(link.WithCodecs(link.JSON))
	a, err := link.Start(w.A(), conf, link.Borrowed)
	if err != nil {
		t.Fatal(err)
	}
	b, err := link.Start(drop, conf, link.Borrowed)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	for _, l := range []link.Link{a, b} {
		if werr := l.WaitOpen(ctx(t)); werr != nil {
			t.Fatal(werr)
		}
	}
	why := make(chan error, 1)
	if _, serr := link.ServeServerStream(b, stream, func(c context.Context, _ item, out *link.Sender[bigItem]) error {
		defer func() { why <- context.Cause(c) }()
		for i := range 3 {
			if sendErr := out.Send(c, bigItem{i, make([]byte, 600)}); sendErr != nil {
				return sendErr
			}
		}
		return nil
	}); serr != nil {
		t.Fatal(serr)
	}
	s, err := link.CallServerStream[item, bigItem](ctx(t), a, stream, item{})
	if err != nil {
		t.Fatal(err)
	}
	var got []int
	var end error
	for it, err := range s.All(ctx(t)) {
		if err != nil {
			end = err
			break
		}
		got = append(got, it.N)
	}
	var se *link.StatusError
	if !errors.As(end, &se) || se.Code != link.CodeResourceExhausted {
		t.Fatalf("the stream ended with %v after the items %v, want RESOURCE_EXHAUSTED and no gap", end, got)
	}
	if len(got) != 0 {
		t.Fatalf("items %v arrived before the failed one", got)
	}
	select {
	case cause := <-why:
		if !errors.As(cause, &se) || se.Code != link.CodeResourceExhausted {
			t.Fatalf("the handler learned %v", cause)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the handler was not cancelled")
	}
	if _, err := s.Recv(ctx(t)); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("Recv after the failure: %v", err)
	}
}
