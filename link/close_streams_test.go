package link_test

import (
	"errors"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

func TestCloseInTheMiddleOfStreamsAndASend(t *testing.T) {
	p := newJSONPair(t, link.WithMaxCalls(1))
	why := blockedStream(t, p.b)
	s, _ := link.CallServerStream[item, item](ctx(t), p.a, stream, item{})
	if _, err := s.Recv(ctx(t)); err != nil {
		t.Fatal(err)
	}
	queued := make(chan error, 1)
	go func() {
		_, err := link.Call[item, item](ctx(t), p.a, link.Method{ID: 46, Channel: 1}, item{})
		queued <- err
	}()
	reading := make(chan error, 1)
	go func() {
		var err error
		for _, err = range s.All(ctx(t)) { // the reader is slow: the window is full
			time.Sleep(10 * time.Millisecond)
			if err != nil {
				break
			}
		}
		reading <- err
	}()
	time.Sleep(100 * time.Millisecond)
	_ = p.a.Close()
	for name, ch := range map[string]chan error{"queued call": queued, "reader": reading} {
		if err := within(t, ch); !errors.Is(err, link.ErrClosed) {
			t.Errorf("%s got %v, want ErrClosed", name, err)
		}
	}
	if cause := within(t, why); !isUnavailable(cause) {
		t.Fatalf("the sending handler of the peer learned %v", cause)
	}
}
