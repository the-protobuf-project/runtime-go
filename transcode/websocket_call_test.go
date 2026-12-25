package transcode_test

// websocket_call_test.go checks a call over an open WebSocket: the frames, the
// status and the Close (protocol 6.4.5 to 6.4.9).

import (
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode"
	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
)

// statusDoc is a status frame.
type statusDoc struct {
	Status struct {
		Code int
		Name string
	}
	Error *struct {
		Code    int
		Message string
		Status  string
		Details []struct {
			Reason   string
			Metadata map[string]string
		}
	}
	Trailers map[string]string
}

// doc decodes the status frame of a finished call.
func (f closed) doc(t *testing.T) statusDoc {
	t.Helper()
	var d statusDoc
	if err := json.Unmarshal([]byte(f.status), &d); err != nil {
		t.Fatalf("status frame %q: %v", f.status, err)
	}
	return d
}

// failed checks a call that ended in a status frame with a failure, and its Close.
func (f closed) failed(t *testing.T, code int, name, reason, message string, close int) statusDoc {
	t.Helper()
	d := f.doc(t)
	if d.Status.Code != code || d.Status.Name != name || d.Error == nil || d.Error.Status != name ||
		d.Error.Message != message || d.Error.Details[0].Reason != reason || f.code != close || f.reason != name {
		t.Fatalf("status %s, close %d %q; want %s %s %q close %d", f.status, f.code, f.reason, name, reason, message, close)
	}
	return d
}

// blockUntilDone is a handler that waits for the call to end, as one that is
// still working does.
func blockUntilDone(started chan<- struct{}) funcs {
	return funcs{
		stream: func(c *transcode.Call, _ *transcode.Stream) error {
			started <- struct{}{}
			<-c.Context().Done()
			return c.Context().Err()
		},
		duplex: func(c *transcode.Call, d *transcode.Duplex) error {
			started <- struct{}{}
			<-d.Context().Done()
			return d.Context().Err()
		},
	}
}

func TestServerStreamingWithABodyStartsOnItsMessageAndEndsWithStatus(t *testing.T) {
	srv := newServer(t, full{funcs{stream: func(c *transcode.Call, s *transcode.Stream) error {
		s.SetTrailer("X-Request-Id", "r-1")
		return s.Send([]byte(`{"echo":` + string(c.Body) + `}`))
	}}})
	c := srv.open(t, "/v1/watchbody")
	c.message(`{"a": 1}`)
	got := c.finish()
	if len(got.messages) != 1 || got.messages[0] != `{"message":{"echo":{"a": 1}}}` ||
		got.status != `{"status":{"code":0,"name":"OK"},"trailers":{"x-request-id":"r-1"}}` ||
		got.code != 1000 || got.reason != "OK" {
		t.Fatalf("%+v", got)
	}
}

func TestServerStreamingBodyRules(t *testing.T) {
	started := make(chan struct{}, 4)
	srv := newServer(t, full{blockUntilDone(started)})

	t.Run("a second message", func(t *testing.T) {
		c := srv.open(t, "/v1/watchbody")
		c.message("{}")
		<-started
		c.message("{}")
		c.finish().failed(t, 3, "INVALID_ARGUMENT", "UNEXPECTED_MESSAGE", "This method takes exactly one request message.", 4003)
	})
	t.Run("end before the message never starts the handler", func(t *testing.T) {
		c := srv.open(t, "/v1/watchbody")
		c.end()
		c.finish().failed(t, 3, "INVALID_ARGUMENT", "MISSING_MESSAGE", "The request ended without a message.", 4003)
		select {
		case <-started:
			t.Fatal("the handler started without its message")
		default:
		}
	})
	t.Run("a message to a rule without a body", func(t *testing.T) {
		c := srv.open(t, "/v1/watch")
		<-started // It started at once.
		c.message("{}")
		c.finish().failed(t, 3, "INVALID_ARGUMENT", "UNEXPECTED_MESSAGE", "This method takes no request message.", 4003)
	})
}

func TestServerStreamingWithoutABodyStartsAtOnceAndEndIsOptional(t *testing.T) {
	srv := newServer(t, full{funcs{stream: func(_ *transcode.Call, s *transcode.Stream) error {
		return s.Send([]byte("1"))
	}}})
	if got := srv.open(t, "/v1/watch").finish(); got.status != `{"status":{"code":0,"name":"OK"}}` || len(got.messages) != 1 {
		t.Fatalf("%+v", got)
	}
	c := srv.open(t, "/v1/watch")
	c.end()
	if got := c.finish(); got.code != 1000 {
		t.Fatalf("%+v", got)
	}
}

func TestClientStreamingAnswersOneMessageAfterEnd(t *testing.T) {
	srv := newServer(t, full{funcs{duplex: func(c *transcode.Call, d *transcode.Duplex) error {
		var bodies []string
		for {
			message, err := d.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return err
			}
			id, _ := message.Capture("id") // The URL-bound field of every message.
			bodies = append(bodies, id+"="+string(message.Body))
		}
		out, _ := json.Marshal(map[string]any{"got": bodies})
		return d.Send(out)
	}}})
	c := srv.open(t, "/v1/collect/abc")
	c.message(`{"n":1}`)
	c.message(`{"n":2}`)
	c.end()
	got := c.finish()
	if len(got.messages) != 1 || got.messages[0] != `{"message":{"got":["abc={\"n\":1}","abc={\"n\":2}"]}}` ||
		got.status != `{"status":{"code":0,"name":"OK"}}` {
		t.Fatalf("%+v", got)
	}
}

func TestClientStreamingNeedsExactlyOneResponse(t *testing.T) {
	var second error
	srv := newServer(t, full{funcs{duplex: func(_ *transcode.Call, d *transcode.Duplex) error {
		if d.Send([]byte("1")) != nil {
			return errors.New("the first Send failed")
		}
		second = d.Send([]byte("2"))
		return nil
	}}})
	c := srv.open(t, "/v1/sink")
	c.end()
	if got := c.finish(); len(got.messages) != 1 || got.status != `{"status":{"code":0,"name":"OK"}}` || second == nil {
		t.Fatalf("%+v, second Send %v", got, second)
	}

	srv = newServer(t, full{funcs{duplex: func(*transcode.Call, *transcode.Duplex) error { return nil }}})
	c = srv.open(t, "/v1/sink")
	c.end()
	got := c.finish()
	got.failed(t, 13, "INTERNAL", "MISSING_RESPONSE", "The handler returned no response.", 4013)
	if len(got.messages) != 0 {
		t.Fatalf("a message went out with the failure: %q", got.messages)
	}
}

func TestBidirectionalEndClosesOnlyTheClientsSide(t *testing.T) {
	srv := newServer(t, full{funcs{duplex: func(_ *transcode.Call, d *transcode.Duplex) error {
		for {
			body, err := d.Recv()
			if errors.Is(err, io.EOF) {
				return d.Send([]byte(`"after end"`))
			}
			if err != nil {
				return err
			}
			if err := d.Send(body); err != nil {
				return err
			}
		}
	}}})
	c := srv.open(t, "/v1/chat/r1")
	c.message("1")
	c.message("2")
	c.end()
	got := c.finish()
	want := []string{`{"message":1}`, `{"message":2}`, `{"message":"after end"}`}
	if strings.Join(got.messages, "|") != strings.Join(want, "|") || got.code != 1000 {
		t.Fatalf("%+v", got)
	}
}

func TestProtoCodecUsesBinaryMessagesAndTextControlFrames(t *testing.T) {
	srv := newServer(t, full{funcs{duplex: func(_ *transcode.Call, d *transcode.Duplex) error {
		for {
			body, err := d.Recv()
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			if err := d.Send(append(body, 0xff)); err != nil {
				return err
			}
		}
	}}})
	c := srv.open(t, "/v1/chat/r1", header{"Sec-WebSocket-Protocol", "transcode.v1.proto"})
	c.binary([]byte{1, 2})
	c.end()
	got := c.finish()
	if len(got.messages) != 1 || got.messages[0] != "\x01\x02\xff" || got.status != `{"status":{"code":0,"name":"OK"}}` {
		t.Fatalf("%+v", got)
	}
}

func TestStatusFrameCarriesTheErrorTheTrailersAndTheMappedClose(t *testing.T) {
	srv := newServer(t, full{funcs{stream: func(c *transcode.Call, s *transcode.Stream) error {
		s.SetTrailer("x-request-id", "r-1")
		return c.Errorf(apierr.NotFound, "gone")
	}}})
	got := srv.open(t, "/v1/watch").finish()
	want := `{"status":{"code":5,"name":"NOT_FOUND"},"error":{"code":404,"message":"gone","status":"NOT_FOUND",` +
		`"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"test.example.com",` +
		`"metadata":{"method":"t.v1.S.Watch"},"reason":"NOT_FOUND"}]},"trailers":{"x-request-id":"r-1"}}`
	if got.status != want || got.code != 4005 || got.reason != "NOT_FOUND" {
		t.Fatalf("status %s\nwant   %s\nclose %d %q", got.status, want, got.code, got.reason)
	}
}

func TestEveryCodeHasItsCloseAndAnOverrideMovesIt(t *testing.T) {
	for code := apierr.OK; code <= apierr.Unauthenticated; code++ {
		var handled error
		if code != apierr.OK {
			handled = apierr.New(code, "x")
		}
		want := map[apierr.Code]int{apierr.OK: 1000}
		closeOf := func(overrides map[apierr.Code]int) int {
			if v, ok := overrides[code]; ok {
				return v
			}
			if v, ok := want[code]; ok {
				return v
			}
			return 4000 + int(code)
		}
		// Watch has the global table, which moves UNAVAILABLE to 4503; Chat has
		// the method table, which also moves ALREADY_EXISTS to 4409.
		for _, tc := range []struct {
			target    string
			overrides map[apierr.Code]int
		}{
			{"/v1/watch", map[apierr.Code]int{apierr.Unavailable: 4503}},
			{"/v1/chat/r", map[apierr.Code]int{apierr.Unavailable: 4503, apierr.AlreadyExists: 4409}},
		} {
			srv := newServer(t, full{funcs{
				stream: func(*transcode.Call, *transcode.Stream) error { return handled },
				duplex: func(*transcode.Call, *transcode.Duplex) error { return handled },
			}})
			got := srv.open(t, tc.target).finish()
			if got.code != closeOf(tc.overrides) || got.reason != code.String() || got.doc(t).Status.Code != int(code) {
				t.Fatalf("%s %s: close %d %q, status %s", tc.target, code, got.code, got.reason, got.status)
			}
			if code == apierr.OK && strings.Contains(got.status, "error") {
				t.Fatalf("OK carries an error: %s", got.status)
			}
		}
	}
}

func TestMalformedFramesAreStatusFramesNotCloses(t *testing.T) {
	started := make(chan struct{}, 8)
	srv := newServer(t, full{blockUntilDone(started)})
	for name, frame := range map[string]string{
		"not JSON":           "not json",
		"empty":              "",
		"an array":           "[]",
		"a string":           `"message"`,
		"no key":             "{}",
		"two keys":           `{"message":1,"end":{}}`,
		"a repeated key":     `{"message":1,"message":2}`,
		"a key not allowed":  `{"status":{"code":0}}`,
		"an unknown key":     `{"hello":1}`,
		"trailing data":      `{"message":1} {}`,
		"a truncated object": `{"message":`,
	} {
		t.Run(name, func(t *testing.T) {
			c := srv.open(t, "/v1/chat/r1")
			<-started
			c.text(frame)
			c.finish().failed(t, 3, "INVALID_ARGUMENT", "MALFORMED_FRAME",
				"The frame is not a JSON object with exactly one of the keys \"message\" and \"end\".", 4003)
		})
	}
}

func TestAnyFrameAfterEndIsRefused(t *testing.T) {
	started := make(chan struct{}, 8)
	srv := newServer(t, full{blockUntilDone(started)})
	for name, send := range map[string]func(*client){
		"a message":    func(c *client) { c.message("1") },
		"a second end": func(c *client) { c.end() },
		"garbage":      func(c *client) { c.text("garbage") },
	} {
		t.Run(name, func(t *testing.T) {
			c := srv.open(t, "/v1/chat/r1")
			<-started
			c.end()
			send(c)
			c.finish().failed(t, 3, "INVALID_ARGUMENT", "MESSAGE_AFTER_END", "A frame arrived after \"end\".", 4003)
		})
	}
}

func TestWrongTypeForTheCodecIsA1003WithNoStatus(t *testing.T) {
	started := make(chan struct{}, 8)
	srv := newServer(t, full{blockUntilDone(started)})

	c := srv.open(t, "/v1/chat/r1") // JSON: a binary message.
	<-started
	c.binary([]byte("{}"))
	if got := c.finish(); got.code != 1003 || got.status != "" {
		t.Fatalf("%+v", got)
	}

	c = srv.open(t, "/v1/chat/r1", header{"Sec-WebSocket-Protocol", "transcode.v1.proto"}) // Proto: a message key.
	<-started
	c.message("{}")
	if got := c.finish(); got.code != 1003 || got.status != "" {
		t.Fatalf("%+v", got)
	}

	c = srv.open(t, "/v1/chat/r1", header{"Sec-WebSocket-Protocol", "transcode.v1.proto"}) // Proto: other text is a frame error.
	<-started
	c.text("nonsense")
	c.finish().failed(t, 3, "INVALID_ARGUMENT", "MALFORMED_FRAME",
		"The frame is not a JSON object with exactly one of the keys \"message\" and \"end\".", 4003)
}

func TestProtocolClosesSendNoStatus(t *testing.T) {
	started := make(chan struct{}, 8)
	srv := newServer(t, full{blockUntilDone(started)}, transcode.WithWebSocket(transcode.WebSocketOptions{MaxMessageSize: 16}))
	cases := map[string]struct {
		send func(*client)
		code int
	}{
		"an unmasked frame": {func(c *client) { c.writeRaw(frameBytes(true, 1, false, []byte("{}"))) }, 1002},
		"a reserved bit":    {func(c *client) { c.writeRaw([]byte{0xc1, 0x80, 1, 2, 3, 4}) }, 1002},
		"invalid UTF-8 split across fragments": {func(c *client) {
			c.writeRaw(frameBytes(false, 1, true, []byte("\xe2\x82")))
			c.writeRaw(frameBytes(true, 0, true, []byte("x")))
		}, 1007},
		"a message over the limit": {func(c *client) { c.text(strings.Repeat("x", 17)) }, 1009},
		"fragments over the limit": {func(c *client) {
			c.writeRaw(frameBytes(false, 1, true, []byte(strings.Repeat("x", 9))))
			c.writeRaw(frameBytes(true, 0, true, []byte(strings.Repeat("x", 9))))
		}, 1009},
		"a malformed Close": {func(c *client) { c.writeRaw(frameBytes(true, 8, true, []byte{0x03, 0xed})) }, 1002}, // Code 1005.
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			c := srv.open(t, "/v1/chat/r1")
			<-started
			tc.send(c)
			if got := c.finish(); got.code != tc.code || got.status != "" {
				t.Fatalf("%+v, want close %d and no status", got, tc.code)
			}
		})
	}
}

func TestFragmentedMessageWithControlFramesBetweenIsOneMessage(t *testing.T) {
	got := make(chan string, 1)
	srv := newServer(t, full{funcs{duplex: func(_ *transcode.Call, d *transcode.Duplex) error {
		body, err := d.Recv()
		got <- string(body)
		return err
	}}})
	c := srv.open(t, "/v1/chat/r1")
	c.writeRaw(frameBytes(false, 1, true, []byte("{\"message\":\"h\xc3")))
	c.writeRaw(frameBytes(true, 9, true, []byte("p")))
	c.writeRaw(frameBytes(true, 10, true, nil))
	c.writeRaw(frameBytes(true, 0, true, []byte("\xa9llo\"}")))
	if op, p := c.read(); op != 10 || string(p) != "p" {
		t.Fatalf("got %d %q, want the Pong", op, p)
	}
	if body := <-got; body != "\"h\xc3\xa9llo\"" {
		t.Fatalf("body %q", body)
	}
	c.end()
	c.finish()
}

func TestClientCloseBeforeStatusIsADisconnect(t *testing.T) {
	started := make(chan struct{}, 1)
	hk := newHooks()
	srv := newServer(t, full{blockUntilDone(started)}, transcode.Use(hk))
	c := srv.open(t, "/v1/chat/r1")
	<-started
	c.closeWith(1000)
	if got := c.finish(); got.code != 1000 || got.status != "" {
		t.Fatalf("%+v: the Close is echoed and no status is sent", got)
	}
	if o := <-hk.completes; o.Err == nil || o.Err.Code != apierr.Cancelled {
		t.Fatalf("outcome %+v, want CANCELLED", o)
	}
}

func TestDeadlineCoversTheWholeCallWhenOneIsSet(t *testing.T) {
	started := make(chan struct{}, 1)
	srv := newServer(t, full{blockUntilDone(started)})
	c := srv.open(t, "/v1/chat/r1", header{"Grpc-Timeout", "100m"})
	<-started
	c.finish().failed(t, 4, "DEADLINE_EXCEEDED", "DEADLINE_EXCEEDED", "The deadline expired.", 4004)

	// With none sent and none configured, nothing ends the call.
	done := make(chan struct{})
	srv = newServer(t, full{funcs{duplex: func(c *transcode.Call, d *transcode.Duplex) error {
		select {
		case <-d.Context().Done():
			return d.Context().Err()
		case <-time.After(300 * time.Millisecond):
			close(done)
			return nil
		}
	}}})
	srv.open(t, "/v1/chat/r1").finish()
	<-done
}

func TestPanicIsAnInternalStatusFrame(t *testing.T) {
	srv := newServer(t, full{funcs{duplex: func(*transcode.Call, *transcode.Duplex) error { panic("boom") }}})
	got := srv.open(t, "/v1/chat/r1").finish()
	d := got.failed(t, 13, "INTERNAL", "GATEWAY_PANIC", "Internal error.", 4013)
	if d.Error.Code != 500 || strings.Contains(got.status, "boom") {
		t.Fatalf("%s", got.status)
	}
}

func TestCompletionRunsOnceWithTheFinalOutcome(t *testing.T) {
	hk := newHooks()
	srv := newServer(t, full{funcs{duplex: func(c *transcode.Call, d *transcode.Duplex) error {
		return c.Errorf(apierr.Aborted, "x")
	}, stream: echo.stream}}, transcode.Use(hk))
	srv.open(t, "/v1/chat/r1").finish()
	o := <-hk.completes
	if o.Err == nil || o.Err.Code != apierr.Aborted || o.Err.HTTP != 409 {
		t.Fatalf("outcome %+v", o)
	}
	srv.open(t, "/v1/watch").finish()
	if o := <-hk.completes; o.Err != nil || o.Status != 101 {
		t.Fatalf("outcome %+v", o)
	}
	if n := len(hk.completes); n != 0 {
		t.Fatalf("%d more completions", n)
	}
	if n := len(hk.routes); n != 2 {
		t.Fatalf("middleware ran %d times for 2 calls", n)
	}
}

func TestIdleTimeoutIsADisconnectWithClose1001(t *testing.T) {
	started := make(chan struct{}, 1)
	hk := newHooks()
	srv := newServer(t, full{blockUntilDone(started)}, transcode.Use(hk),
		transcode.WithWebSocket(transcode.WebSocketOptions{IdleTimeout: 50 * time.Millisecond, WriteTimeout: time.Second}))
	c := srv.open(t, "/v1/chat/r1")
	if got := c.finish(); got.code != 1001 || got.status != "" {
		t.Fatalf("%+v", got)
	}
	if o := <-hk.completes; o.Err == nil || o.Err.Code != apierr.Cancelled {
		t.Fatalf("outcome %+v", o)
	}
}

func TestServerPingsOnItsInterval(t *testing.T) {
	started := make(chan struct{}, 1)
	srv := newServer(t, full{blockUntilDone(started)},
		transcode.WithWebSocket(transcode.WebSocketOptions{PingInterval: 10 * time.Millisecond}))
	c := srv.open(t, "/v1/chat/r1")
	if op, _ := c.read(); op != 9 {
		t.Fatalf("opcode %d, want a Ping", op)
	}
	c.closeWith(1000)
	c.finish()
}

func TestShutdownEndsOpenCallsWithUnavailable(t *testing.T) {
	started := make(chan struct{}, 1)
	srv := newServer(t, full{blockUntilDone(started)})
	c := srv.open(t, "/v1/chat/r1")
	<-started

	shutdown := make(chan error, 1)
	go func() {
		ctx, cancel := ctxTimeout(10 * time.Second)
		defer cancel()
		shutdown <- srv.h.Shutdown(ctx)
	}()
	c.finish().failed(t, 14, "UNAVAILABLE", "SHUTTING_DOWN", "The server is shutting down.", 4503)
	if err := <-shutdown; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if r := srv.dial(t, "GET", "/v1/chat/r1", handshake()).refused(503); r.reason() != "SHUTTING_DOWN" {
		t.Fatalf("%+v", r)
	}
}

func TestShutdownGivesUpWhenTheClientDoesNotAnswer(t *testing.T) {
	started := make(chan struct{}, 1)
	srv := newServer(t, full{blockUntilDone(started)}, transcode.WithWebSocket(transcode.WebSocketOptions{WriteTimeout: 5 * time.Second}))
	srv.open(t, "/v1/chat/r1")
	<-started
	ctx, cancel := ctxTimeout(100 * time.Millisecond)
	defer cancel()
	if err := srv.h.Shutdown(ctx); err == nil {
		t.Fatal("Shutdown returned nil with a call still open")
	}
}

func TestStatusCodeNumbersAreInTheFrame(t *testing.T) {
	srv := newServer(t, full{funcs{stream: func(c *transcode.Call, _ *transcode.Stream) error {
		return c.Errorf(apierr.Code(7), "no")
	}}})
	if got := srv.open(t, "/v1/watch").finish(); !strings.HasPrefix(got.status, `{"status":{"code":`+strconv.Itoa(7)+`,"name":"PERMISSION_DENIED"},"error":`) {
		t.Fatalf("%s", got.status)
	}
}
