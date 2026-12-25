package transcode_test

// channels_open_test.go checks opening a channel and refusing the open
// (protocol 6.5.2, 6.5.3).

import (
	"fmt"
	"testing"

	"github.com/the-protobuf-project/runtime-go/transcode"
	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/middleware"
)

func TestARefusedOpenIsAStatusWithTheHTTPStatusItWouldHaveHad(t *testing.T) {
	rec := newRecorder()
	rec.reject = func(cx *middleware.RouteCx) error {
		if cx.Request.Header.Get("X-Deny") != "" {
			return apierr.New(apierr.Unauthenticated, "who are you")
		}
		return nil
	}
	srv := newChannelServer(t, full{funcs{
		stream: func(*transcode.Call, *transcode.Stream) error { return nil },
		bind: func(c *transcode.Call) error {
			if c.Path["room"] == "locked" {
				return transcodeError(403)
			}
			return nil
		},
	}}, quiet, transcode.Use(rec))
	c := srv.channels(t)

	c.open(1, "/v1/nowhere")
	if d := c.next(); d.Error.Code != 404 || d.Status.Name != "NOT_FOUND" {
		t.Errorf("unknown path: %+v", d)
	}
	c.open(2, "/v1/postonly")
	if d := c.next(); d.Error.Code != 405 {
		t.Errorf("a path bound to another method only: %+v", d)
	}
	c.open(3, "/v1/plain")                                           // Unary methods are refused, as they are on a socket.
	c.failure(3, "INVALID_ARGUMENT", "WEBSOCKET_NOT_SUPPORTED", 400) // It names its own status.
	c.open(4, "/v1/chat/locked")                                     // The URL binding of step 5.
	if d := c.next(); d.Error.Code != 403 || d.Status.Name != "PERMISSION_DENIED" {
		t.Errorf("binding: %+v", d)
	}
	c.open(5, "/v1/watch", `"metadata":{"x-deny":"1"}`) // Middleware, step 6.
	if d := c.next(); d.Error.Code != 401 || d.Status.Name != "UNAUTHENTICATED" {
		t.Errorf("middleware: %+v", d)
	}
	outcomes := rec.waitComplete(t, 1) // The completion phase runs for it, once.
	if outcomes[0].Status != 401 || outcomes[0].Err == nil {
		t.Errorf("outcome %+v", outcomes[0])
	}
	c.open(6, "/v1/watch") // None of them ended the connection.
	c.ok(6)
}

func TestADispatcherThatCannotStreamRefusesTheOpen(t *testing.T) {
	srv := newChannelServer(t, streamOnly{full{funcs{stream: func(*transcode.Call, *transcode.Stream) error { return nil }}}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/collect/x")
	c.failure(1, "UNIMPLEMENTED", "UNIMPLEMENTED", 501)
}

func TestAMalformedOpenIsAStatusOnItsChannel(t *testing.T) {
	srv := newChannelServer(t, full{funcs{stream: func(*transcode.Call, *transcode.Stream) error { return nil }}}, quiet)
	c := srv.channels(t)
	bad := []string{
		`{}`, `[]`, `"/v1/watch"`, `null`, `{"path":1}`, `{"path":"v1/watch"}`, `{"path":"/v1/watch","credit":-1}`,
		`{"path":"/v1/watch","credit":2147483648}`, `{"path":"/v1/watch","credit":"8"}`, `{"path":"/v1/watch","credit":1.5}`,
		`{"path":"/v1/watch","credit":null}`, `{"path":"/v1/watch","extra":1}`, `{"path":"/v1/watch","path":"/v1/watch"}`,
		`{"path":"/v1/watch","metadata":[]}`, `{"path":"/v1/watch","metadata":{"a":1}}`,
		`{"path":"/v1/watch","metadata":{"bad name":"v"}}`, `{"path":"/v1/watch","metadata":{"a":"x\ny"}}`,
		`{"path":"/v1/watch","metadata":{"A":"1","a":"2"}}`, `{"path":"/v1/%zz"}`,
	}
	for i, open := range bad {
		n := i + 1
		c.send(`{"channel":%d,"open":%s}`, n, open)
		d := c.next()
		if d.Channel != n || d.Error == nil || d.Error.Details[0].Reason != "MALFORMED_FRAME" || d.Error.Code != 400 {
			t.Errorf("%s: %+v", open, d)
		}
	}
	// Each used its number up, and none of them ended the connection.
	c.open(len(bad)+1, "/v1/watch")
	c.ok(len(bad) + 1)
}

func TestMetadataThatDescribesTheConnectionIsRefused(t *testing.T) {
	rec := newRecorder()
	srv := newChannelServer(t, full{funcs{stream: func(*transcode.Call, *transcode.Stream) error { return nil }}}, quiet, transcode.Use(rec))
	c := srv.channels(t)
	names := []string{"host", "Host", "origin", "Cookie", "forwarded", "x-forwarded-for", "X-Forwarded-Host", "x-real-ip",
		"sec-websocket-key", "Sec-Fetch-Site", "connection", "upgrade", "keep-alive", "te", "trailer",
		"transfer-encoding", "proxy-authenticate", "proxy-authorization"}
	for i, name := range names {
		n := i + 1
		c.open(n, "/v1/watch", fmt.Sprintf(`"metadata":{"x-fine":"1",%q:"v"}`, name))
		d := c.failure(n, "INVALID_ARGUMENT", "METADATA_NOT_ALLOWED", 400)
		if d.Error.Details[0].Metadata != nil && d.Error.Details[0].Metadata["method"] != "" {
			t.Errorf("%s: %+v", name, d)
		}
	}
	if len(rec.seen()) != 0 {
		t.Errorf("middleware ran for a refused open: %v", rec.seen())
	}
}

func TestMetadataIsLaidOverTheUpgradeHeaders(t *testing.T) {
	rec := newRecorder()
	srv := newChannelServer(t, full{funcs{stream: func(*transcode.Call, *transcode.Stream) error { return nil }}}, quiet, transcode.Use(rec))
	c := srv.channels(t, header{"Authorization", "Bearer upgrade"}, header{"X-Kept", "k"}, header{"X-Replaced", "old"})
	c.open(1, "/v1/watch", `"metadata":{"authorization":"Bearer channel","X-Replaced":"new","X-Added":"a"}`)
	c.open(2, "/v1/watch")
	c.statuses(2)
	byAuth := map[string]map[string]string{}
	for _, h := range rec.seen() {
		byAuth[h.Get("Authorization")] = map[string]string{"kept": h.Get("X-Kept"), "replaced": h.Get("X-Replaced"), "added": h.Get("X-Added")}
	}
	if got := byAuth["Bearer channel"]; got["kept"] != "k" || got["replaced"] != "new" || got["added"] != "a" {
		t.Errorf("channel 1 saw %v", got)
	}
	if got := byAuth["Bearer upgrade"]; got["kept"] != "k" || got["replaced"] != "old" || got["added"] != "" {
		t.Errorf("channel 2 saw %v (metadata of one channel must not reach another)", got)
	}
}

func TestChannelNumbers(t *testing.T) {
	srv := newChannelServer(t, full{funcs{stream: func(*transcode.Call, *transcode.Stream) error { return nil }}}, quiet)

	t.Run("a number that is not larger is a protocol error", func(t *testing.T) {
		for _, second := range []int{5, 3} {
			c := srv.channels(t)
			c.open(5, "/v1/watch")
			c.ok(5)
			c.open(second, "/v1/watch")
			c.closes(1002)
		}
	})
	t.Run("a refused open uses its number up", func(t *testing.T) {
		c := srv.channels(t)
		c.open(2, "/v1/nowhere")
		c.next()
		c.open(2, "/v1/watch")
		c.closes(1002)
	})
	t.Run("a frame for a channel that was never opened", func(t *testing.T) {
		c := srv.channels(t)
		c.open(1, "/v1/watch")
		c.ok(1)
		c.send(`{"channel":9,"message":{}}`)
		c.closes(1002)
	})
	t.Run("a frame for a channel that has ended is ignored", func(t *testing.T) {
		c := srv.channels(t)
		c.open(1, "/v1/watch")
		c.ok(1)
		for _, f := range []string{`"message":{}`, `"end":{}`, `"cancel":{}`, `"credit":3`} {
			c.send(`{"channel":1,%s}`, f)
		}
		c.open(2, "/v1/watch") // Still a connection, and nothing was sent for channel 1.
		c.ok(2)
	})
	t.Run("a number that was skipped is not a channel that was never opened", func(t *testing.T) {
		c := srv.channels(t)
		c.open(5, "/v1/watch")
		c.ok(5)
		c.send(`{"channel":3,"cancel":{}}`)
		c.open(6, "/v1/watch")
		c.ok(6)
	})
	t.Run("the largest number", func(t *testing.T) {
		c := srv.channels(t)
		c.open(2147483647, "/v1/watch")
		c.ok(2147483647)
	})
}
