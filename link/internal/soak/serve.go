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

// Callee holds what one link received as the serving side of the workload.
type Callee struct {
	t  testing.TB
	mu sync.Mutex

	pubs   [4]int         // acknowledged publishes taken, in order
	calls  [4]map[int]int // executions of each request
	client [2]int         // items of the client streams taken
	server [2]int         // items of the server streams sent
	bidi   [2]int         // items of the bidi streams echoed
	wg     sync.WaitGroup
}

// Serve installs the subscriptions and handlers of the workload on l. They end
// with ctx; Wait waits for their goroutines.
func Serve(ctx context.Context, t testing.TB, l link.Link) *Callee {
	c := &Callee{t: t}
	for i := range topics {
		c.calls[i] = map[int]int{}
		sub, err := l.Subscribe(ctx, topics[i])
		if err != nil {
			t.Fatal(err)
		}
		c.wg.Add(1)
		go c.collect(i, sub)
		if _, err := l.Serve(methods[i], c.echo(i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range client {
		for m, h := range map[link.Method]link.StreamHandler{client[i]: c.upload(i), server[i]: c.download(i), bidi[i]: c.exchange(i)} {
			if _, err := l.ServeStream(m, h); err != nil {
				t.Fatal(err)
			}
		}
	}
	return c
}

// Wait waits for the goroutines of the subscriptions; call it after ctx ended.
func (c *Callee) Wait() { c.wg.Wait() }

func (c *Callee) collect(i int, sub <-chan link.Message) {
	defer c.wg.Done()
	for m := range sub {
		tick()
		c.mu.Lock()
		want := c.pubs[i]
		c.pubs[i]++
		c.mu.Unlock()
		if !bytes.Equal(m.Bytes(), payload(byte(i), want)) {
			c.t.Errorf("channel %d: message %d arrived where %d was due (exactly once, in order)", topics[i].Channel, number(m.Bytes()), want)
		}
	}
}

func (c *Callee) echo(i int) link.Handler {
	return func(_ context.Context, r link.Request) (any, error) {
		tick()
		c.mu.Lock()
		c.calls[i][number(r.Bytes())]++
		c.mu.Unlock()
		return r.Bytes(), nil
	}
}

func (c *Callee) upload(i int) link.StreamHandler {
	return func(ctx context.Context, s *link.Served) (any, error) {
		n := 0
		for {
			var b []byte
			if err := s.Recv(ctx, &b); err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				return nil, err
			}
			if !bytes.Equal(b, payload(byte(10+i), n)) {
				c.t.Errorf("client stream %d: item %d arrived where %d was due", i, number(b), n)
			}
			n++
			tick()
		}
		c.mu.Lock()
		c.client[i] += n
		c.mu.Unlock()
		return payload(byte(20+i), n), nil
	}
}

func (c *Callee) download(i int) link.StreamHandler {
	return func(ctx context.Context, s *link.Served) (any, error) {
		var req []byte
		if err := s.Request(&req); err != nil {
			return nil, err
		}
		for n := range number(req) {
			if err := s.Send(ctx, payload(byte(30+i), n)); err != nil {
				return nil, err
			}
			tick()
		}
		c.mu.Lock()
		c.server[i] += number(req)
		c.mu.Unlock()
		return nil, nil
	}
}

func (c *Callee) exchange(i int) link.StreamHandler {
	return func(ctx context.Context, s *link.Served) (any, error) {
		for {
			var b []byte
			if err := s.Recv(ctx, &b); err != nil {
				if errors.Is(err, io.EOF) {
					return nil, nil
				}
				return nil, err
			}
			if err := s.Send(ctx, b); err != nil {
				return nil, err
			}
			tick()
			c.mu.Lock()
			c.bidi[i]++
			c.mu.Unlock()
		}
	}
}

// Verify checks that the callee took exactly what the plan sent, once each.
func (c *Callee) Verify(p Plan) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range topics {
		if c.pubs[i] != p.Pubs {
			c.t.Errorf("topic %d: %d publishes taken, want %d", topics[i].ID, c.pubs[i], p.Pubs)
		}
		if len(c.calls[i]) != p.Calls {
			c.t.Errorf("method %d: %d requests handled, want %d", methods[i].ID, len(c.calls[i]), p.Calls)
		}
		for n, times := range c.calls[i] {
			if times != 1 {
				c.t.Errorf("method %d: request %d handled %d times", methods[i].ID, n, times)
			}
		}
	}
	for i := range client {
		if c.client[i] != p.Client || c.server[i] != p.Server || c.bidi[i] != p.Bidi {
			c.t.Errorf("streams %d: items taken: client %d of %d, server %d of %d, bidi %d of %d",
				i, c.client[i], p.Client, c.server[i], p.Server, c.bidi[i], p.Bidi)
		}
	}
}
