package ws_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

var bg = context.Background()

// recv reads the next message, failing the test if none comes.
func recv(t *testing.T, c *ws.Conn) ws.Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(bg, 5*time.Second)
	defer cancel()
	m, err := c.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	return m
}

func TestFragmentsAreReassembledAcrossControlFrames(t *testing.T) {
	c, p := pipe(t, ws.Config{})
	go func() {
		p.send(false, ws.OpText, "hel")
		p.send(true, ws.OpPing, "mid")
		p.send(false, ws.OpContinuation, "lo, ")
		p.send(true, ws.OpPong, "")
		p.send(true, ws.OpContinuation, "world")
	}()
	op, payload := p.read()
	if op != ws.OpPong || string(payload) != "mid" {
		t.Fatalf("got %d %q, want the Pong of the Ping between fragments", op, payload)
	}
	if m := recv(t, c); m.Op != ws.OpText || string(m.Data) != "hello, world" {
		t.Fatalf("got %d %q", m.Op, m.Data)
	}
}

func TestTextSplitInsideARuneIsValid(t *testing.T) {
	c, p := pipe(t, ws.Config{})
	go func() {
		p.send(false, ws.OpText, "\xe2\x82") // The first two bytes of the euro sign.
		p.send(true, ws.OpContinuation, "\xac!")
	}()
	if m := recv(t, c); string(m.Data) != "\xe2\x82\xac!" {
		t.Fatalf("got %q", m.Data)
	}
}

func TestInvalidUTF8IsRefusedAsSoonAsItIsSeen(t *testing.T) {
	cases := map[string][]string{
		"split, the rest is not a continuation": {"\xe2\x82", "a"},
		"an overlong encoding":                  {"\xc0\x80"},
		"a surrogate":                           {"\xed\xa0\x80"},
		"cut off at the final fragment":         {"\xe2\x82"},
	}
	for name, fragments := range cases {
		t.Run(name, func(t *testing.T) {
			c, p := pipe(t, ws.Config{})
			go func() {
				for i, f := range fragments {
					op := ws.OpContinuation
					if i == 0 {
						op = ws.OpText
					}
					p.send(i == len(fragments)-1, op, f)
				}
			}()
			p.expectClose(1007)
			waitDead(t, c)
			var pe *ws.ProtocolError
			if !errors.As(c.Err(), &pe) || pe.Code != 1007 {
				t.Fatalf("Err = %v, want 1007", c.Err())
			}
		})
	}
}

func TestBinaryIsNotCheckedAsText(t *testing.T) {
	c, p := pipe(t, ws.Config{})
	go p.send(true, ws.OpBinary, "\xff\xfe")
	if m := recv(t, c); m.Op != ws.OpBinary || string(m.Data) != "\xff\xfe" {
		t.Fatalf("got %d %q", m.Op, m.Data)
	}
}

func TestFramingErrorsAre1002(t *testing.T) {
	long := []byte(strings.Repeat("x", 126))
	cases := map[string][]byte{
		"an unmasked frame":                frameBytes(true, 0, 1, false, []byte("hi")),
		"a reserved bit":                   frameBytes(true, 0x40, 1, true, []byte("hi")),
		"a reserved opcode":                frameBytes(true, 0, 3, true, nil),
		"a fragmented ping":                frameBytes(false, 0, 9, true, nil),
		"a control frame over 125":         frameBytes(true, 0, 9, true, long),
		"a continuation with no start":     frameBytes(true, 0, 0, true, []byte("x")),
		"a data frame inside a message":    append(frameBytes(false, 0, 1, true, []byte("a")), frameBytes(true, 0, 1, true, []byte("b"))...),
		"a length not minimal":             {0x81, 0xfe, 0x00, 0x05, 1, 2, 3, 4, 'h', 'i', 'h', 'e', 'y'},
		"a 64-bit length not minimal":      {0x81, 0xff, 0, 0, 0, 0, 0, 0, 0, 5, 1, 2, 3, 4},
		"a 64-bit length with the top bit": {0x82, 0xff, 0x80, 0, 0, 0, 0, 0, 0, 5, 1, 2, 3, 4},
	}
	for name, b := range cases {
		t.Run(name, func(t *testing.T) {
			c, p := pipe(t, ws.Config{})
			go p.raw(b)
			p.expectClose(1002)
			waitDead(t, c)
			var pe *ws.ProtocolError
			if !errors.As(c.Err(), &pe) || pe.Code != 1002 {
				t.Fatalf("Err = %v, want 1002", c.Err())
			}
		})
	}
}

func TestOversizeIsRefusedBeforeThePayloadIsRead(t *testing.T) {
	c, p := pipe(t, ws.Config{MaxMessage: 10})
	// Only the header of an 11-byte frame is sent: the refusal cannot wait for
	// the payload.
	go p.raw(frameBytes(true, 0, 2, true, make([]byte, 11))[:6])
	p.expectClose(1009)
	waitDead(t, c)
}

func TestOversizeCountsFragmentsTogether(t *testing.T) {
	c, p := pipe(t, ws.Config{MaxMessage: 10})
	go func() {
		p.send(false, ws.OpBinary, "123456")
		p.send(true, ws.OpContinuation, "789012")
	}()
	p.expectClose(1009)
	waitDead(t, c)

	c, p = pipe(t, ws.Config{MaxMessage: 10})
	go func() {
		p.send(false, ws.OpBinary, "12345")
		p.send(true, ws.OpContinuation, "67890")
	}()
	if m := recv(t, c); len(m.Data) != 10 {
		t.Fatalf("a message of exactly the limit was refused: %q", m.Data)
	}
}

func TestClientCloseIsEchoedAndEndsReading(t *testing.T) {
	c, p := pipe(t, ws.Config{})
	go p.send(true, ws.OpClose, closeBody(1000)+"bye")
	p.expectClose(1000)
	waitDead(t, c)
	var ce *ws.CloseError
	if !errors.As(c.Err(), &ce) || ce.Code != 1000 || ce.Reason != "bye" {
		t.Fatalf("Err = %v", c.Err())
	}
}

func TestMalformedCloseIs1002(t *testing.T) {
	cases := map[string]string{
		"one byte": "\x03",
		"1005":     closeBody(1005),
		"1006":     closeBody(1006),
		"1015":     closeBody(1015),
		"999":      closeBody(999),
		"0":        closeBody(0),
		"1016":     closeBody(1016),
		"2999":     closeBody(2999),
		"5000":     closeBody(5000),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			_, p := pipe(t, ws.Config{})
			go p.send(true, ws.OpClose, body)
			p.expectClose(1002)
		})
	}
}

// TestCloseReasonNotUTF8Is1007: a Close reason is text, and invalid text is
// 1007 wherever it arrives (RFC 6455 8.1).
func TestCloseReasonNotUTF8Is1007(t *testing.T) {
	_, p := pipe(t, ws.Config{})
	go p.send(true, ws.OpClose, closeBody(1000)+"\xff")
	p.expectClose(1007)
}

func TestListedCloseCodesAreEchoed(t *testing.T) {
	for _, code := range []int{1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 1012, 1013, 1014, 3000, 4015, 4999} {
		_, p := pipe(t, ws.Config{})
		go p.send(true, ws.OpClose, closeBody(code))
		p.expectClose(code)
	}
}

func TestEmptyCloseIsEchoedEmpty(t *testing.T) {
	_, p := pipe(t, ws.Config{})
	go p.send(true, ws.OpClose, "")
	if op, body := p.read(); op != ws.OpClose || len(body) != 0 {
		t.Fatalf("got %d %q", op, body)
	}
}
