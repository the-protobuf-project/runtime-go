package link_test

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
)

var stream = link.Method{ID: 44, Channel: 2}

type item struct{ N int }

func newJSONPair(t testing.TB, opts ...link.Option) *pair {
	return newPair(t, cfg(append([]link.Option{link.WithCodecs(link.JSON)}, opts...)...))
}

func TestServerStreamWithASlowConsumer(t *testing.T) {
	p := newJSONPair(t)
	var sent atomic.Int32
	const n, window = 40, 4
	stop, err := link.ServeServerStream(p.b, stream, func(c context.Context, q item, out *link.Sender[item]) error {
		for i := range q.N {
			if err := out.Send(c, item{i}); err != nil {
				return err
			}
			sent.Add(1)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	s, err := link.CallServerStream[item, item](ctx(t), p.a, stream, item{n})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	time.Sleep(300 * time.Millisecond) // the consumer reads nothing: credit is the only buffer
	if got := sent.Load(); got != window {
		t.Fatalf("the server sent %d items to a consumer that read none, the window is %d", got, window)
	}
	want := 0
	for v, err := range s.All(ctx(t)) {
		if err != nil || v.N != want {
			t.Fatalf("item %d: %+v %v", want, v, err)
		}
		want++
		if want%10 == 0 {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if want != n {
		t.Fatalf("got %d items, want %d", want, n)
	}
	if _, err := s.Recv(ctx(t)); !errors.Is(err, io.EOF) {
		t.Fatalf("after the end: %v", err)
	}
}

func TestServerStreamEndsWithAStatusAfterItsItems(t *testing.T) {
	p := newJSONPair(t)
	stop, _ := link.ServeServerStream(p.b, stream, func(c context.Context, q item, out *link.Sender[item]) error {
		for i := range 3 {
			if err := out.Send(c, item{i}); err != nil {
				return err
			}
		}
		return &link.StatusError{Code: 5, Detail: []byte("gone")}
	})
	defer stop()
	s, err := link.CallServerStream[item, item](ctx(t), p.a, stream, item{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var got []int
	var last error
	for v, err := range s.All(ctx(t)) {
		if err != nil {
			last = err
			break
		}
		got = append(got, v.N)
	}
	var se *link.StatusError
	if len(got) != 3 || !errors.As(last, &se) || se.Code != 5 || string(se.Detail) != "gone" {
		t.Fatalf("items %v, error %v", got, last)
	}
}

func TestClientStreamWithASlowServer(t *testing.T) {
	p := newJSONPair(t)
	const n = 30
	stop, _ := link.ServeClientStream(p.b, stream, func(c context.Context, in *link.Receiver[item]) (item, error) {
		sum := 0
		for v, err := range in.All(c) {
			if err != nil {
				return item{}, err
			}
			sum += v.N
			time.Sleep(5 * time.Millisecond)
		}
		return item{sum}, nil
	})
	defer stop()
	s, err := link.OpenClientStream[item, item](ctx(t), p.a, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	start := time.Now()
	want := 0
	for i := range n {
		if serr := s.Send(ctx(t), item{i}); serr != nil {
			t.Fatal(serr)
		}
		want += i
	}
	got, err := s.CloseAndRecv(ctx(t))
	if err != nil || got.N != want {
		t.Fatalf("got %+v, %v; want %d", got, err, want)
	}
	if time.Since(start) < n*5*time.Millisecond/2 {
		t.Fatalf("a sender of %d items finished in %v: the slow server did not slow it", n, time.Since(start))
	}
}

func TestBidiStreamEchoes(t *testing.T) {
	p := newJSONPair(t)
	stop, _ := link.ServeBidiStream(p.b, stream, func(c context.Context, in *link.Receiver[item], out *link.Sender[item]) error {
		for v, err := range in.All(c) {
			if err != nil {
				return err
			}
			if err := out.Send(c, item{v.N * 2}); err != nil {
				return err
			}
		}
		return nil
	})
	defer stop()
	s, err := link.OpenBidiStream[item, item](ctx(t), p.a, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	go func() {
		for i := range 25 {
			if serr := s.Send(ctx(t), item{i}); serr != nil {
				t.Error(serr)
				return
			}
		}
		if serr := s.CloseSend(ctx(t)); serr != nil {
			t.Error(serr)
		}
	}()
	want := 0
	for v, err := range s.All(ctx(t)) {
		if err != nil || v.N != want*2 {
			t.Fatalf("reply %d: %+v %v", want, v, err)
		}
		want++
	}
	if want != 25 {
		t.Fatalf("got %d replies", want)
	}
	if err := s.Send(ctx(t), item{}); !errors.Is(err, link.ErrInvalidArgument) {
		t.Fatalf("Send after CloseSend: %v", err)
	}
}
