package ws_test

import (
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

func TestSendPartsWritesOneFrameOfTheJoinedParts(t *testing.T) {
	c, p := pipe(t, ws.Config{})
	if err := c.SendParts(context.Background(), ws.OpText, []byte(`{"channel":1,`), []byte(`"message":`), nil, []byte("2}")); err != nil {
		t.Fatal(err)
	}
	if op, got := p.read(); op != ws.OpText || string(got) != `{"channel":1,"message":2}` {
		t.Fatalf("%d %q", op, got)
	}
	// A frame of the 16-bit and of the 64-bit length form.
	for _, n := range []int{300, 70000} {
		if err := c.SendParts(context.Background(), ws.OpBinary, make([]byte, n/2), make([]byte, n-n/2)); err != nil {
			t.Fatal(err)
		}
		if op, got := p.read(); op != ws.OpBinary || len(got) != n {
			t.Fatalf("%d %d", op, len(got))
		}
	}
}

func TestOnIdleChoosesTheCloseThatAnswersIdleness(t *testing.T) {
	c, p := pipe(t, ws.Config{IdleTimeout: 50 * time.Millisecond, OnIdle: func() (int, string) { return 1000, "quiet" }})
	op, payload := p.read()
	if op != ws.OpClose || string(payload) != closeBody(1000)+"quiet" {
		t.Fatalf("%d %q", op, payload)
	}
	waitDead(t, c)
}
