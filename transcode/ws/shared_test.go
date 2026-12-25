package ws_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// Frames gathered into one write are the frames that would have been written
// one by one: all of them, in order, the large ones too, and the Close last.
func TestSharedKeepsEveryFrameInOrder(t *testing.T) {
	c, p := pipe(t, ws.Config{Shared: true, WriteTimeout: 5 * time.Second})
	const frames = 500
	text := func(n int) string {
		if n%50 == 0 { // Larger than what is gathered.
			return fmt.Sprint(n, strings.Repeat("x", 20<<10))
		}
		return fmt.Sprint(n)
	}
	go func() {
		for n := range frames {
			if err := c.SendParts(context.Background(), ws.OpText, []byte(text(n))); err != nil {
				return
			}
		}
		c.Close(1000, "")
	}()
	for n := range frames {
		if op, got := p.read(); op != ws.OpText || string(got) != text(n) {
			t.Fatalf("frame %d: opcode %d, %d bytes", n, op, len(got))
		}
	}
	p.expectClose(1000)
}
