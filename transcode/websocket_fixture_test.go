package transcode_test

// websocket_fixture_test.go is a gateway with streaming methods of every shape,
// served by a real listener, and a client written against RFC 6455 that shares
// no code with the runtime.

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode"
	"github.com/the-protobuf-project/runtime-go/transcode/codec"
	"github.com/the-protobuf-project/runtime-go/transcode/middleware"
	"github.com/the-protobuf-project/runtime-go/transcode/route"
)

// Handler indexes of the streaming fixture.
const (
	sWatch     = iota // GET  /v1/watch           server streaming, no body
	sWatchBody        // POST /v1/watchbody       server streaming, body
	sCollect          // POST /v1/collect/{id}    client streaming, body
	sChat             // PATCH /v1/chat/{room}    bidirectional, body
	sPlain            // GET  /v1/plain           unary
	sPostOnly         // POST /v1/postonly        unary
	sSink             // GET  /v1/sink            client streaming, body
)

// streamTable builds the route table of the streaming fixture.
func streamTable() *route.Table {
	lit := func(parts ...string) []route.Match {
		out := make([]route.Match, 0, len(parts))
		for _, p := range parts {
			out = append(out, route.Literal(p))
		}
		return out
	}
	idCapture := func(name string) []route.Capture {
		return []route.Capture{{Field: []string{name}, JSON: name, Start: 2, End: 3}}
	}
	table := route.NewTable([]route.Route{
		{Method: "GET", Segments: lit("v1", "watch"), Template: "/v1/watch", Handler: sWatch},
		{Method: "POST", Segments: lit("v1", "watchbody"), Template: "/v1/watchbody", Handler: sWatchBody, Body: true},
		{Method: "POST", Segments: append(lit("v1", "collect"), route.Single()), Captures: idCapture("id"),
			Template: "/v1/collect/{id}", Handler: sCollect, Body: true},
		{Method: "PATCH", Segments: append(lit("v1", "chat"), route.Single()), Captures: idCapture("room"),
			Template: "/v1/chat/{room}", Handler: sChat, Body: true},
		{Method: "GET", Segments: lit("v1", "plain"), Template: "/v1/plain", Handler: sPlain},
		{Method: "POST", Segments: lit("v1", "postonly"), Template: "/v1/postonly", Handler: sPostOnly},
		{Method: "GET", Segments: lit("v1", "sink"), Template: "/v1/sink", Handler: sSink, Body: true},
	}, []route.Method{
		{Name: "Watch", FullName: "t.v1.S.Watch", ServerStream: true},
		{Name: "WatchBody", FullName: "t.v1.S.WatchBody", ServerStream: true},
		{Name: "Collect", FullName: "t.v1.S.Collect", ClientStream: true},
		{Name: "Chat", FullName: "t.v1.S.Chat", ClientStream: true, ServerStream: true, Status: 1},
		{Name: "Plain", FullName: "t.v1.S.Plain"},
		{Name: "PostOnly", FullName: "t.v1.S.PostOnly"},
		{Name: "Sink", FullName: "t.v1.S.Sink", ClientStream: true},
	})
	return table.WithStatus(statusTables(), true).WithCloseCodes(closeTables())
}

// funcs are the handlers a test gives the fixture dispatcher.
type funcs struct {
	stream func(*transcode.Call, *transcode.Stream) error
	duplex func(*transcode.Call, *transcode.Duplex) error
	bind   func(*transcode.Call) error
}

// full is a dispatcher with every optional interface.
type full struct{ f funcs }

func (full) Dispatch(*transcode.Call) (*transcode.Reply, error) {
	return transcode.NewReply(200, nil), nil
}
func (d full) DispatchStream(c *transcode.Call, s *transcode.Stream) error { return d.f.stream(c, s) }
func (d full) DispatchDuplex(c *transcode.Call, x *transcode.Duplex) error { return d.f.duplex(c, x) }
func (d full) BindUpgrade(c *transcode.Call) error {
	if d.f.bind == nil {
		return nil
	}
	return d.f.bind(c)
}

// streamOnly can serve a server-streaming call and no more.
type streamOnly struct{ full }

func (streamOnly) DispatchDuplex() {} // A different signature: not a DuplexDispatcher.

// fixtureRegistry has both codecs of protocol 6.4.4.
func fixtureRegistry(withProto bool) *codec.Registry {
	entries := []codec.Entry{{Name: "json", MediaTypes: []string{"application/json"}, Framing: codec.JSONArray}}
	if withProto {
		entries = append(entries, codec.Entry{Name: "proto", MediaTypes: []string{"application/protobuf"},
			Framing: codec.LengthPrefixed, Index: 1})
	}
	return codec.NewRegistry(entries)
}

// server is a running gateway and its handler.
type server struct {
	*httptest.Server
	h *transcode.Handler
}

// newServer serves the fixture; opts reach transcode.New.
func newServer(t *testing.T, d transcode.Dispatcher, opts ...transcode.Option) *server {
	t.Helper()
	h := transcode.New(streamTable(), fixtureRegistry(true), d, "test.example.com", opts...)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &server{Server: srv, h: h}
}

// header is one request header, in order; a list allows repeats and omissions.
type header [2]string

// handshake is a valid upgrade request's headers.
func handshake(extra ...header) []header {
	return append([]header{
		{"Upgrade", "websocket"}, {"Connection", "Upgrade"},
		{"Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="}, {"Sec-WebSocket-Version", "13"},
	}, extra...)
}

// without removes every header of a name.
func without(hs []header, name string) []header {
	var out []header
	for _, h := range hs {
		if !strings.EqualFold(h[0], name) {
			out = append(out, h)
		}
	}
	return out
}

// client is one connection: the response to its handshake, and frames.
type client struct {
	t    *testing.T
	nc   net.Conn
	br   *bufio.Reader
	resp *http.Response
	body []byte
}

// dial sends a request with a method and headers, and reads the response.
func (s *server) dial(t *testing.T, method, target string, hs []header) *client {
	t.Helper()
	nc, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", s.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nc.Close() })
	var req bytes.Buffer
	fmt.Fprintf(&req, "%s %s HTTP/1.1\r\nHost: %s\r\n", method, target, s.Listener.Addr())
	for _, h := range hs {
		fmt.Fprintf(&req, "%s: %s\r\n", h[0], h[1])
	}
	req.WriteString("\r\n")
	_ = nc.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err = nc.Write(req.Bytes()); err != nil {
		t.Fatal(err)
	}
	c := &client{t: t, nc: nc, br: bufio.NewReader(nc)}
	c.resp, err = http.ReadResponse(c.br, nil) //nolint:bodyclose // Closed by the cleanup below.
	if err != nil {
		t.Fatalf("response: %v", err)
	}
	t.Cleanup(func() { _ = c.resp.Body.Close() })
	if c.resp.StatusCode != 101 {
		c.body, _ = io.ReadAll(c.resp.Body)
	}
	return c
}

// open dials and requires the 101.
func (s *server) open(t *testing.T, target string, hs ...header) *client {
	t.Helper()
	c := s.dial(t, "GET", target, append(handshake(), hs...))
	if c.resp.StatusCode != 101 {
		t.Fatalf("status %d, want 101: %s", c.resp.StatusCode, c.body)
	}
	return c
}

// refusal is the envelope of a refused upgrade.
type refusal struct {
	Error struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
		Details []struct {
			Reason   string            `json:"reason"`
			Metadata map[string]string `json:"metadata"`
		} `json:"details"`
	} `json:"error"`
}

// refused requires an HTTP error and returns its envelope.
func (c *client) refused(status int) refusal {
	c.t.Helper()
	var r refusal
	if c.resp.StatusCode != status {
		c.t.Fatalf("status %d, want %d: %s", c.resp.StatusCode, status, c.body)
	}
	if err := json.Unmarshal(c.body, &r); err != nil {
		c.t.Fatalf("body %q: %v", c.body, err)
	}
	return r
}

// reason is the reason of the one ErrorInfo.
func (r refusal) reason() string {
	if len(r.Error.Details) == 0 {
		return ""
	}
	return r.Error.Details[0].Reason
}

// writeRaw writes bytes as they are.
func (c *client) writeRaw(b []byte) {
	_ = c.nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, _ = c.nc.Write(b)
}

// frameBytes encodes a client frame.
func frameBytes(fin bool, op byte, masked bool, payload []byte) []byte {
	b0 := op
	if fin {
		b0 |= 0x80
	}
	var m byte
	if masked {
		m = 0x80
	}
	out := []byte{b0}
	switch n := len(payload); {
	case n < 126:
		out = append(out, m|byte(n))
	case n < 1<<16:
		out = append(out, m|126, byte(n>>8), byte(n))
	default:
		out = binary.BigEndian.AppendUint64(append(out, m|127), uint64(n))
	}
	if !masked {
		return append(out, payload...)
	}
	key := []byte{9, 8, 7, 6}
	out = append(out, key...)
	for i, b := range payload {
		out = append(out, b^key[i&3])
	}
	return out
}

// text, binary and end send whole masked frames.
func (c *client) text(s string)   { c.writeRaw(frameBytes(true, 1, true, []byte(s))) }
func (c *client) binary(b []byte) { c.writeRaw(frameBytes(true, 2, true, b)) }
func (c *client) end()            { c.text(`{"end":{}}`) }
func (c *client) message(s string) {
	c.text(`{"message":` + s + `}`)
}

// closeWith sends a Close.
func (c *client) closeWith(code int) {
	c.writeRaw(frameBytes(true, 8, true, binary.BigEndian.AppendUint16(nil, uint16(code))))
}

// read reads one server frame.
func (c *client) read() (op byte, payload []byte) {
	c.t.Helper()
	_ = c.nc.SetReadDeadline(time.Now().Add(10 * time.Second))
	var h [2]byte
	if _, err := io.ReadFull(c.br, h[:]); err != nil {
		c.t.Fatalf("read: %v", err)
	}
	if h[0]&0xf0 != 0x80 || h[1]&0x80 != 0 {
		c.t.Fatalf("bad server frame % x", h)
	}
	n := int(h[1] & 0x7f)
	switch n {
	case 126:
		var l [2]byte
		_, _ = io.ReadFull(c.br, l[:])
		n = int(binary.BigEndian.Uint16(l[:]))
	case 127:
		var l [8]byte
		_, _ = io.ReadFull(c.br, l[:])
		n = int(binary.BigEndian.Uint64(l[:]))
	}
	payload = make([]byte, n)
	if _, err := io.ReadFull(c.br, payload); err != nil {
		c.t.Fatalf("read payload: %v", err)
	}
	return h[0] & 0x0f, payload
}

// closed is how a call ended: the frames before the Close, and the Close.
type closed struct {
	messages []string
	status   string // the status frame as sent, "" when none
	code     int
	reason   string
}

// finish reads to the Close, answers it, and expects the server to close.
func (c *client) finish() closed {
	c.t.Helper()
	var out closed
	for {
		op, p := c.read()
		switch op {
		case 1:
			if bytes.HasPrefix(p, []byte(`{"status"`)) {
				if out.status != "" {
					c.t.Fatalf("a second status frame: %s", p)
				}
				out.status = string(p)
				continue
			}
			if out.status != "" {
				c.t.Fatalf("a frame after status: %s", p)
			}
			out.messages = append(out.messages, string(p))
		case 2:
			out.messages = append(out.messages, string(p))
		case 9: // A Ping: answer it and go on.
			c.writeRaw(frameBytes(true, 10, true, p))
		case 8:
			if len(p) >= 2 {
				out.code, out.reason = int(binary.BigEndian.Uint16(p)), string(p[2:])
			}
			c.writeRaw(frameBytes(true, 8, true, p))
			if _, err := c.br.ReadByte(); err != io.EOF && !isReset(err) {
				c.t.Fatalf("connection stayed open after the Close: %v", err)
			}
			return out
		default:
			c.t.Fatalf("opcode %d", op)
		}
	}
}

// isReset is a reset connection, which also ends a closed call.
func isReset(err error) bool { return err != nil && strings.Contains(err.Error(), "reset") }

// hooks records what middleware saw.
type hooks struct {
	routes    chan *middleware.RouteCx
	completes chan middleware.Outcome
}

func newHooks() *hooks {
	return &hooks{routes: make(chan *middleware.RouteCx, 4), completes: make(chan middleware.Outcome, 4)}
}

func (*hooks) Name() string { return "hooks" }
func (h *hooks) OnRoute(cx *middleware.RouteCx) error {
	h.routes <- cx
	return nil
}
func (h *hooks) OnComplete(_ *middleware.CallCx, o middleware.Outcome) { h.completes <- o }
