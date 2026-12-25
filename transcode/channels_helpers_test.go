package transcode_test

// channels_helpers_test.go is a gateway that serves protocol 6.5, and a client of
// its connection of channels that shares no code with the runtime.

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/the-protobuf-project/runtime-go/transcode"
)

// channelPath is the endpoint of the fixture.
const channelPath = "/v1/channels"

// channelProtocol is the subprotocol of a connection of channels.
const channelProtocol = "transcode.v1.channels.json"

// quiet turns the timers that would add frames to a test off: a test that wants
// one sets it.
var quiet = transcode.WebSocketOptions{PingInterval: -1, IdleTimeout: -1}

// newChannelServer serves the streaming fixture with the channel endpoint on.
func newChannelServer(t *testing.T, d transcode.Dispatcher, o transcode.WebSocketOptions, opts ...transcode.Option) *server {
	t.Helper()
	h := transcode.New(streamTable().WithChannels(channelPath), fixtureRegistry(true), d, "test.example.com",
		append([]transcode.Option{transcode.WithWebSocket(o)}, opts...)...)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &server{Server: srv, h: h}
}

// conn is a client of a connection of channels.
type conn struct {
	*client

	// states makes frame return the state frames of a channel, which every call
	// has and which most tests are not about.
	states bool
}

// passes reports whether a text frame is one the test does not want to see.
func (c *conn) passes(p []byte) bool {
	return !c.states && bytes.Contains(p, []byte(`,"state":"`))
}

// channels opens a connection with the subprotocol of protocol 6.5.1.
func (s *server) channels(t *testing.T, hs ...header) *conn {
	t.Helper()
	return &conn{client: s.open(t, channelPath, append([]header{{"Sec-WebSocket-Protocol", channelProtocol}}, hs...)...)}
}

// send writes a frame as one text message.
func (c *conn) send(format string, args ...any) { c.text(fmt.Sprintf(format, args...)) }

// open sends an open frame for a path, with optional extra keys of the open
// object given as JSON members.
func (c *conn) open(n int, path string, members ...string) {
	extra := ""
	for _, m := range members {
		extra += "," + m
	}
	c.send(`{"channel":%d,"open":{"path":%q%s}}`, n, path, extra)
}

// frame reads the next text frame, answering a Ping, and fails on a Close.
func (c *conn) frame() string {
	c.t.Helper()
	for {
		op, p := c.read()
		switch op {
		case 1:
			if c.passes(p) {
				continue
			}
			return string(p)
		case 9:
			c.writeRaw(frameBytes(true, 10, true, p))
		case 10: // A Pong answers a Ping of the client.
		default:
			c.t.Fatalf("opcode %d, payload %q, want a text frame", op, p)
		}
	}
}

// expect requires the next frame to be exactly want.
func (c *conn) expect(want string) {
	c.t.Helper()
	if got := c.frame(); got != want {
		c.t.Fatalf("frame %s, want %s", got, want)
	}
}

// closeCode reads to the Close frame, answers it, and returns its code and
// reason. Text frames before it fail the test unless skip is true.
func (c *conn) closeCode(skip bool) (int, string) {
	c.t.Helper()
	for {
		op, p := c.read()
		switch op {
		case 8:
			c.writeRaw(frameBytes(true, 8, true, p))
			if len(p) < 2 {
				return 0, ""
			}
			return int(binary.BigEndian.Uint16(p)), string(p[2:])
		case 9:
			c.writeRaw(frameBytes(true, 10, true, p))
		case 10:
		case 1:
			if !skip && !c.passes(p) {
				c.t.Fatalf("frame %s before the Close", p)
			}
		default:
			c.t.Fatalf("opcode %d before the Close", op)
		}
	}
}

// closes requires the connection to close with a code.
func (c *conn) closes(code int) {
	c.t.Helper()
	got, reason := c.closeCode(false)
	if got != code {
		c.t.Fatalf("Close %d %q, want %d", got, reason, code)
	}
	if _, err := c.br.ReadByte(); err != io.EOF && !isReset(err) {
		c.t.Fatalf("the connection stayed open after the Close: %v", err)
	}
}

// repeat builds a JSON string of n bytes of padding, for messages of a size.
func repeat(n int) string { return `"` + strings.Repeat("x", n-2) + `"` }

var _ = context.Background
