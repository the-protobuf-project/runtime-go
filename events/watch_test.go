package events

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/dynamicpb"
)

// A Watch is what a connection's ChangeObserver (runtime-go/database/repox)
// is: something told the name of every record a write committed.
var _ interface {
	Changed(ctx context.Context, name string)
} = (*Watch[*dynamicpb.Message])(nil)

func TestWatchFansOutToEverySubscriber(t *testing.T) {
	w := NewWatch(WatchSpec[*dynamicpb.Message]{Pattern: "tasks/*", Get: tasks{}.get})
	a, _, cancelA := w.Subscribe(context.Background())
	defer cancelA()
	b, _, cancelB := w.Subscribe(context.Background())
	defer cancelB()

	w.Changed(context.Background(), "tasks/1")
	w.Changed(context.Background(), "tasks/2")
	for _, ch := range []<-chan string{a, b} {
		if got := []string{recv(t, ch), recv(t, ch)}; got[0] != "tasks/1" || got[1] != "tasks/2" {
			t.Errorf("a subscriber got %v, want both names in order", got)
		}
	}
}

func TestWatchHearsOnlyItsPattern(t *testing.T) {
	w := NewWatch(WatchSpec[*dynamicpb.Message]{Pattern: "projects/*/tasks/*", Get: tasks{}.get})
	ch, _, cancel := w.Subscribe(context.Background())
	defer cancel()
	for _, name := range []string{
		"projects/p/robots/r", "projects/p", "projects/p/tasks/t/runs/1", "tasks/t",
		"projects/p/tasks", "projects//tasks/t", "projects/p/tasks/t",
	} {
		w.Changed(context.Background(), name)
	}
	if got := recv(t, ch); got != "projects/p/tasks/t" {
		t.Fatalf("got %q, want the one name the pattern matches", got)
	}
	select {
	case name := <-ch:
		t.Errorf("heard %q outside the pattern", name)
	default:
	}
}

func TestWatchOverflowTellsTheSubscriberToReread(t *testing.T) {
	w := NewWatch(WatchSpec[*dynamicpb.Message]{Pattern: "tasks/*", Get: tasks{}.get, Buffer: 2})
	ch, overflowed, cancel := w.Subscribe(context.Background())
	defer cancel()
	if overflowed() {
		t.Fatal("a new subscription reports an overflow")
	}
	for i := range 5 {
		w.Changed(context.Background(), fmt.Sprintf("tasks/%d", i))
	}
	if got := []string{recv(t, ch), recv(t, ch)}; got[0] != "tasks/0" || got[1] != "tasks/1" {
		t.Errorf("the queue kept %v, want the first two", got)
	}
	if !overflowed() {
		t.Fatal("names were dropped and overflowed() is false")
	}
	if overflowed() {
		t.Error("overflowed() reports the same overflow twice")
	}
	w.Changed(context.Background(), "tasks/9")
	if got := recv(t, ch); got != "tasks/9" || overflowed() {
		t.Errorf("after an overflow got %q (overflowed %v), want the queue working again", got, overflowed())
	}
}

func TestWatchCancelEndsTheSubscription(t *testing.T) {
	w := NewWatch(WatchSpec[*dynamicpb.Message]{Pattern: "tasks/*", Get: tasks{}.get})
	ch, _, cancel := w.Subscribe(context.Background())
	cancel()
	cancel() // twice is harmless
	w.Changed(context.Background(), "tasks/1")
	if _, open := <-ch; open {
		t.Error("the channel is open after cancel")
	}

	ctx, stop := context.WithCancel(context.Background())
	ch, _, cancel = w.Subscribe(ctx)
	defer cancel()
	stop()
	select {
	case _, open := <-ch:
		if open {
			t.Error("the channel delivered after its context ended")
		}
	case <-time.After(time.Second):
		t.Fatal("the channel stayed open after its context ended")
	}
	if n := w.subscribers(); n != 0 {
		t.Errorf("%d subscribers left, want none", n)
	}
}

func TestWatchIsSafeForConcurrentUse(t *testing.T) {
	w := NewWatch(WatchSpec[*dynamicpb.Message]{Pattern: "tasks/*", Get: tasks{}.get, Buffer: 4})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 200 {
				w.Changed(context.Background(), fmt.Sprintf("tasks/%d-%d", i, j))
			}
		})
		wg.Go(func() {
			for range 20 {
				ch, overflowed, cancel := w.Subscribe(context.Background())
				select {
				case <-ch:
				default:
				}
				overflowed()
				cancel()
			}
		})
	}
	wg.Wait()
	if n := w.subscribers(); n != 0 {
		t.Errorf("%d subscribers left, want none", n)
	}
}

func recv(t *testing.T, ch <-chan string) string {
	t.Helper()
	select {
	case name := <-ch:
		return name
	case <-time.After(time.Second):
		t.Fatal("no name arrived")
		return ""
	}
}
