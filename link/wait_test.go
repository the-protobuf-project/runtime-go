package link_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
)

func TestBlockedCallWaitsForAnEntryAndIsAbandonedByContext(t *testing.T) {
	p := newPair(t, cfg(link.WithMaxCalls(1)))
	w := newWaiting()
	stop, _ := p.b.Serve(method, w.handle)
	defer stop()
	second := link.Method{ID: 42, Channel: 2}
	stop2, _ := p.b.Serve(second, func(context.Context, link.Request) (any, error) { return []byte("two"), nil })
	defer stop2()

	first := make(chan error, 1)
	go func() { _, err := link.Call[raw, raw](ctx(t), p.a, method, nil); first <- err }()
	<-w.entered

	// The table of issued calls has one entry: this call waits for it, and its context ends the wait.
	c, cancel := context.WithTimeout(ctx(t), 200*time.Millisecond)
	defer cancel()
	if _, err := link.Call[raw, raw](c, p.a, second, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("abandoned call: %v", err)
	}
	if p.a.Counters().Get(core.WouldBlock) == 0 {
		t.Fatal("the call never waited")
	}

	// Without a deadline of its own it waits until the entry is free, then goes through.
	done := make(chan string, 1)
	go func() {
		got, err := link.Call[raw, raw](ctx(t), p.a, second, nil)
		done <- fmt.Sprintf("%s %v", got, err)
	}()
	select {
	case got := <-done:
		t.Fatalf("returned before the entry was free: %s", got)
	case <-time.After(200 * time.Millisecond):
	}
	close(w.release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if got := <-done; got != "two <nil>" {
		t.Fatalf("got %q", got)
	}
}

func TestSlowSubscriberIsBackPressureNotLoss(t *testing.T) {
	p := newPair(t, cfg(link.WithSubscribeBuffer(1)))
	c := ctx(t)
	sub, _ := p.b.Subscribe(c, acked)
	const n = 20
	published := make(chan error, 1)
	go func() {
		for i := range n {
			if err := p.a.Publish(c, acked, []byte{byte(i)}); err != nil {
				published <- err
				return
			}
		}
		published <- nil
	}()
	defer func() {
		if err := <-published; err != nil {
			t.Error(err)
		}
	}()
	for i := range n {
		time.Sleep(15 * time.Millisecond)
		select {
		case m := <-sub:
			if m.Bytes()[0] != byte(i) {
				t.Fatalf("message %d arrived as %d", i, m.Bytes()[0])
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("message %d never arrived", i)
		}
	}
	if p.b.Counters().Get(core.RefusedBusy) == 0 {
		t.Fatal("a queue of one never said BUSY")
	}
}

func TestSendsOfOneChannelKeepTheirOrder(t *testing.T) {
	p := newPair(t, cfg())
	c := ctx(t)
	sub, _ := p.b.Subscribe(c, acked)
	const n = 200
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range n {
			if err := p.a.Publish(c, acked, []byte{byte(i)}); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for i := range n {
		select {
		case m := <-sub:
			if m.Bytes()[0] != byte(i) {
				t.Fatalf("message %d arrived as %d", i, m.Bytes()[0])
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("message %d never arrived", i)
		}
	}
	wg.Wait()
}

func TestSeveralServicesOnOneLink(t *testing.T) {
	p := newPair(t, cfg(link.WithCodecs(link.JSON)))
	for i := range 6 {
		m := link.Method{ID: 50 + i, Channel: 1 + i%3}
		stop, err := link.Serve(p.b, m, func(_ context.Context, q string) (string, error) { return fmt.Sprintf("%s/%d", q, i), nil })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(stop)
	}
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := link.Method{ID: 50 + i, Channel: 1 + i%3}
			if got, err := link.Call[string, string](ctx(t), p.a, m, "x"); err != nil || got != fmt.Sprintf("x/%d", i) {
				t.Errorf("service %d: %q %v", i, got, err)
			}
		}()
	}
	wg.Wait()
}
