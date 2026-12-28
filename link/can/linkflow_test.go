package can_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
)

// topic is an acknowledged topic of the soak configuration (a table of 40 names).
var topic = link.Topic{ID: 33, Channel: 1, Acknowledged: true}

func body(i, size int) []byte {
	b := make([]byte, size)
	for j := range b {
		b[j] = byte(i*13 + j)
	}
	return b
}

// publishAll publishes n acknowledged messages from a, one after another, and checks that b gets each one once and in order.
func publishAll(t testing.TB, a, b link.Link, n int, size func(i int) int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(bg, 120*time.Second)
	defer cancel()
	sub, err := b.Subscribe(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan int, n)
	go func() {
		for i := 0; i < n; i++ {
			m, ok := <-sub
			if !ok || !bytes.Equal(m.Bytes(), body(i, size(i))) {
				got <- -1 - i
				return
			}
			got <- i
		}
	}()
	for i := 0; i < n; i++ {
		if err := a.Publish(ctx, topic, body(i, size(i))); err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
	}
	for i := 0; i < n; i++ {
		select {
		case g := <-got:
			if g != i {
				t.Fatalf("message %d arrived where %d was due, or changed", -1-g, i)
			}
		case <-ctx.Done():
			t.Fatalf("message %d did not arrive", i)
		}
	}
}

// sessions is how many sessions the link has opened.
func sessions(l link.Link) uint32 { return l.Counters().Get(core.SessionsOpened) }

// eventually waits up to ten seconds for cond.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}
