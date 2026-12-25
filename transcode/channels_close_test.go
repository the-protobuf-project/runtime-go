package transcode_test

// channels_close_test.go checks how a connection of channels ends (protocol
// 6.5.5).

import (
	"context"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode"
)

func TestFramingErrorsCloseTheConnectionWith1002(t *testing.T) {
	srv := newChannelServer(t, full{funcs{stream: func(*transcode.Call, *transcode.Stream) error { return nil }}}, quiet)
	for _, frame := range []string{
		`not json`, `[]`, `"x"`, `1`, `null`, `{}`, `{"channel":1}`, `{"end":{}}`,
		`{"channel":0,"end":{}}`, `{"channel":-1,"end":{}}`, `{"channel":2147483648,"end":{}}`,
		`{"channel":"1","end":{}}`, `{"channel":1.0,"end":{}}`, `{"channel":1e0,"end":{}}`, `{"channel":null,"end":{}}`,
		`{"channel":1,"end":{},"cancel":{}}`, `{"channel":1,"channel":1,"end":{}}`, `{"channel":1,"end":{},"end":{}}`,
		`{"channel":1,"status":{}}`, `{"channel":1,"error":{}}`, `{"channel":1,"x":1}`, `{"channel":1,"message":}`,
		`{"channel":1,"end":{}} {}`, `{"channel":1,"end":{}}x`, `{"channel":01,"end":{}}`,
		`{"channel":9,"end":{}}`, // never opened
	} {
		c := srv.channels(t)
		c.text(frame)
		code, reason := c.closeCode(false)
		if code != 1002 {
			t.Errorf("%s: Close %d %q, want 1002", frame, code, reason)
		}
	}
}

func TestProtocolClosesOfTheConnection(t *testing.T) {
	srv := newChannelServer(t, full{}, transcode.WebSocketOptions{PingInterval: -1, IdleTimeout: -1, MaxMessageSize: 200})
	t.Run("a binary message is 1003", func(t *testing.T) {
		c := srv.channels(t)
		c.binary([]byte{1})
		c.closes(1003)
	})
	t.Run("text that is not UTF-8 is 1007", func(t *testing.T) {
		c := srv.channels(t)
		c.writeRaw(frameBytes(true, 1, true, []byte{'{', 0xff, '}'}))
		c.closes(1007)
	})
	t.Run("a message over the limit is 1009", func(t *testing.T) {
		c := srv.channels(t)
		c.text(`{"channel":1,"open":{"path":"/v1/watch","metadata":{"a":"` + repeat(300) + `"}}}`)
		c.closes(1009)
	})
	t.Run("a Close of the client is answered with 1000", func(t *testing.T) {
		c := srv.channels(t)
		c.closeWith(1000)
		c.closes(1000)
	})
}

func TestShutdownGivesEveryChannelUnavailableThenClosesWith1001(t *testing.T) {
	started := make(chan struct{}, 4)
	srv := newChannelServer(t, full{blockUntilDone(started)}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/watch")
	c.open(2, "/v1/chat/x")
	c.open(3, "/v1/watch")
	for range 3 {
		<-started
	}
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		done <- srv.h.Shutdown(ctx)
	}()
	got, _ := c.statuses(3)
	for n, d := range got {
		if d.Status.Name != "UNAVAILABLE" || d.Error.Details[0].Reason != "SHUTTING_DOWN" || d.Error.Code != 503 {
			t.Errorf("channel %d: %+v", n, d)
		}
	}
	c.closes(1001)
	if err := <-done; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if again := srv.dial(t, "GET", channelPath, handshake(header{"Sec-WebSocket-Protocol", channelProtocol})); again.resp.StatusCode != 503 {
		t.Errorf("an upgrade after shutdown: %d", again.resp.StatusCode)
	}
}

func TestAChannelOpenedDuringShutdownIsRefusedTheSameWay(t *testing.T) {
	started := make(chan struct{}, 2)
	rec := newRecorder()
	rec.hold = make(chan struct{}) // Keeps the shutdown waiting for a completion hook.
	srv := newChannelServer(t, full{blockUntilDone(started)}, quiet, transcode.Use(rec))
	c := srv.channels(t)
	c.open(1, "/v1/watch")
	<-started
	go func() { _ = srv.h.Shutdown(context.Background()) }()
	c.failure(1, "UNAVAILABLE", "SHUTTING_DOWN", 503)
	c.open(2, "/v1/watch")
	c.failure(2, "UNAVAILABLE", "SHUTTING_DOWN", 503)
	close(rec.hold)
	c.closes(1001)
}

func TestAConnectionWithNoChannelIsClosedWith1000AfterTheIdleTimeout(t *testing.T) {
	srv := newChannelServer(t, full{blockUntilDone(make(chan struct{}, 4))},
		transcode.WebSocketOptions{PingInterval: -1, IdleTimeout: 200 * time.Millisecond})
	t.Run("a silent client", func(t *testing.T) {
		start := time.Now()
		c := srv.channels(t)
		c.closes(1000)
		if took := time.Since(start); took < 150*time.Millisecond {
			t.Errorf("closed after %v", took)
		}
	})
	t.Run("a client that pings keeps the socket but not the idleness", func(t *testing.T) {
		c := srv.channels(t)
		go func() {
			for range 20 {
				c.writeRaw(frameBytes(true, 9, true, nil))
				time.Sleep(40 * time.Millisecond)
			}
		}()
		c.closes(1000)
	})
	t.Run("a channel that was open counts again from its end", func(t *testing.T) {
		c := srv.channels(t)
		c.open(1, "/v1/watch")
		c.send(`{"channel":1,"cancel":{}}`)
		c.failure(1, "CANCELLED", "CANCELLED", 499)
		c.closes(1000)
	})
}

func TestASilentClientWithAChannelOpenIsClosedWith1001(t *testing.T) {
	started := make(chan struct{}, 2)
	rec := newRecorder()
	srv := newChannelServer(t, full{blockUntilDone(started)},
		transcode.WebSocketOptions{PingInterval: -1, IdleTimeout: 200 * time.Millisecond}, transcode.Use(rec))
	c := srv.channels(t)
	c.open(1, "/v1/watch")
	<-started
	c.closes(1001)
	if o := rec.waitComplete(t, 1); o[0].Err == nil {
		t.Errorf("outcome %+v", o[0])
	}
}
