package ws_test

import (
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// Callers that wait for the send queue are served in turn, a message each, which
// is what protocol 6.5.4 promises the channels of a connection. The pipe holds
// nothing, so each read makes room for one frame, and the pause after it lets the
// sender just served come back to wait: both wait at every turn. A caller that is
// not waiting has no turn to lose, so a client that reads at full speed would
// measure the scheduler instead.
func TestWaitingSendersTakeTurns(t *testing.T) {
	c, p := pipe(t, ws.Config{SendQueue: 2})
	for _, name := range []string{"a", "b"} {
		go func() {
			for c.SendParts(context.Background(), ws.OpText, []byte(name)) == nil {
			}
		}()
	}
	time.Sleep(50 * time.Millisecond) // Both fill the queue, then wait.
	for range 3 {                     // What was queued before both waited.
		p.read()
		time.Sleep(5 * time.Millisecond)
	}
	const turns = 40
	count := map[string]int{}
	for range turns {
		_, got := p.read()
		count[string(got)]++
		time.Sleep(5 * time.Millisecond)
	}
	if count["a"] < turns*2/5 || count["b"] < turns*2/5 {
		t.Fatalf("of %d turns a had %d and b had %d", turns, count["a"], count["b"])
	}
}
