package link_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

// holdsItems waits until the caller side of l buffers a full window of RITEMs
// that nobody has taken: the state in which a Recv has an item to return.
func holdsItems(t *testing.T, l link.Link) {
	t.Helper()
	d, ok := l.(interface{ DebugState() string })
	if !ok {
		t.Skip("the link has no DebugState")
	}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		for _, line := range strings.Split(d.DebugState(), "\n") {
			if strings.Contains(line, "stream (caller)") && strings.Contains(line, "items=4/4") {
				return
			}
		}
	}
	t.Fatal("the stream never buffered a full window")
}

// A call that the caller ended has no items to give any more: Recv returns the
// error at once, even when items that arrived before are still buffered. This
// is deterministic: the items are in the buffer before the call is cancelled.
func TestRecvAfterTheContextEndedDropsBufferedItems(t *testing.T) {
	p := newJSONPair(t)
	why := blockedStream(t, p.b)
	c, cancel := context.WithCancel(ctx(t))
	s, err := link.CallServerStream[item, item](c, p.a, stream, item{})
	if err != nil {
		t.Fatal(err)
	}
	holdsItems(t, p.a)
	cancel()
	if cause := within(t, why); !errors.Is(cause, context.Canceled) {
		t.Fatalf("the handler learned %v", cause)
	}
	for i := 0; i < 3; i++ {
		v, err := s.Recv(ctx(t))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Recv %d of a cancelled stream returned %v, %v", i, v, err)
		}
	}
}

// Close is the same: what the caller closed gives no item afterwards.
func TestRecvAfterCloseDropsBufferedItems(t *testing.T) {
	p := newJSONPair(t)
	why := blockedStream(t, p.b)
	s, err := link.CallServerStream[item, item](ctx(t), p.a, stream, item{})
	if err != nil {
		t.Fatal(err)
	}
	holdsItems(t, p.a)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if cause := within(t, why); !errors.Is(cause, context.Canceled) {
		t.Fatalf("the handler learned %v", cause)
	}
	if v, err := s.Recv(ctx(t)); err == nil {
		t.Fatalf("Recv after Close returned the item %v", v)
	}
}

// The items of a call that the peer ended are still delivered before its status.
func TestItemsBeforeAPeerStatusAreDelivered(t *testing.T) {
	p := newJSONPair(t)
	stop, err := link.ServeServerStream(p.b, stream, func(c context.Context, _ item, out *link.Sender[item]) error {
		for i := 0; i < 3; i++ {
			if err := out.Send(c, item{i}); err != nil {
				return err
			}
		}
		return &link.StatusError{Code: 5, Detail: []byte("gone")}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	s, err := link.CallServerStream[item, item](ctx(t), p.a, stream, item{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if v, err := s.Recv(ctx(t)); err != nil || v.N != i {
			t.Fatalf("item %d: %v, %v", i, v, err)
		}
	}
	if _, err := s.Recv(ctx(t)); !errors.Is(err, &link.StatusError{Code: 5}) {
		t.Fatalf("the status: %v", err)
	}
}
