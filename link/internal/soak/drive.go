package soak

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link"
)

// drive sends the plan from one link to its peer, which has called [Serve]. It
// returns when every call, publish and stream has ended.
func drive(ctx context.Context, t testing.TB, from link.Link, p Plan) {
	var wg sync.WaitGroup
	run := func(name string, f func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f(); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		}()
	}
	for i := range topics {
		run("publish", func() error {
			for n := range p.Pubs {
				if err := from.Publish(ctx, topics[i], payload(byte(i), n)); err != nil {
					return err
				}
				tick()
			}
			return nil
		})
		run("call", func() error {
			for n := range p.Calls {
				want := payload(byte(i), n)
				var got []byte
				if err := from.Call(ctx, methods[i], want, &got); err != nil {
					return err
				}
				if !bytes.Equal(got, want) {
					return errors.New("a reply came back changed")
				}
				tick()
			}
			return nil
		})
	}
	for i := range client {
		run("client stream", func() error { return upload(ctx, from, i, p.Client) })
		run("server stream", func() error { return download(ctx, from, i, p.Server) })
		run("bidi stream", func() error { return exchange(ctx, from, i, p.Bidi) })
	}
	wg.Wait()
}

func upload(ctx context.Context, l link.Link, k, n int) error {
	s, err := link.OpenClientStream[[]byte, []byte](ctx, l, client[k])
	if err != nil {
		return err
	}
	defer func() { _ = s.Close() }()
	for i := range n {
		if serr := s.Send(ctx, payload(byte(10+k), i)); serr != nil {
			return serr
		}
		tick()
	}
	got, err := s.CloseAndRecv(ctx)
	if err == nil && !bytes.Equal(got, payload(byte(20+k), n)) {
		err = errors.New("the reply of the client stream is wrong")
	}
	return err
}

func download(ctx context.Context, l link.Link, k, n int) error {
	s, err := link.CallServerStream[[]byte, []byte](ctx, l, server[k], payload(0, n))
	if err != nil {
		return err
	}
	defer func() { _ = s.Close() }()
	next := 0
	for got, err := range s.All(ctx) {
		if err != nil {
			return err
		}
		if !bytes.Equal(got, payload(byte(30+k), next)) {
			return errors.New("an item of the server stream is out of order")
		}
		next++
		tick()
	}
	if next != n {
		return errors.New("the server stream ended early")
	}
	return nil
}

func exchange(ctx context.Context, l link.Link, k, n int) error {
	s, err := link.OpenBidiStream[[]byte, []byte](ctx, l, bidi[k])
	if err != nil {
		return err
	}
	defer func() { _ = s.Close() }()
	sent := make(chan error, 1)
	go func() {
		for i := range n {
			if err := s.Send(ctx, payload(byte(40+k), i)); err != nil {
				sent <- err
				return
			}
			tick()
		}
		sent <- s.CloseSend(ctx)
	}()
	next := 0
	for got, err := range s.All(ctx) {
		if err != nil {
			return err
		}
		if !bytes.Equal(got, payload(byte(40+k), next)) {
			return errors.New("an echo of the bidi stream is out of order")
		}
		next++
		tick()
	}
	if err := <-sent; err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if next != n {
		return errors.New("the bidi stream ended early")
	}
	return nil
}
