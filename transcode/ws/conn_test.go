package ws_test

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

func TestIdleTimeoutIsAClientDisconnectWithClose1001(t *testing.T) {
	c, p := pipe(t, ws.Config{IdleTimeout: 50 * time.Millisecond})
	p.expectClose(1001)
	waitDead(t, c)
	if !errors.Is(c.Err(), ws.ErrIdle) {
		t.Fatalf("Err = %v, want ErrIdle", c.Err())
	}
}

func TestAnyFrameResetsTheIdleTimer(t *testing.T) {
	c, p := pipe(t, ws.Config{IdleTimeout: 500 * time.Millisecond})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 12 { // 600 ms of Pongs against a 500 ms timer.
			p.send(true, ws.OpPong, "")
			time.Sleep(50 * time.Millisecond)
		}
	}()
	<-done
	select {
	case <-c.Dead():
		t.Fatalf("idle although frames kept arriving: %v", c.Err())
	default:
	}
}

func TestIdleTimerIsPausedWhileTheReceiveBufferIsFull(t *testing.T) {
	c, p := pipe(t, ws.Config{IdleTimeout: 100 * time.Millisecond, RecvBuffer: 1})
	go func() {
		for _, s := range []string{"a", "b", "c"} {
			p.send(true, ws.OpBinary, s)
		}
	}()
	// Three times the timeout with nothing read: the client sent something and
	// the gateway stopped reading, so silence says nothing about the client.
	time.Sleep(300 * time.Millisecond)
	select {
	case <-c.Dead():
		t.Fatalf("idle while not reading: %v", c.Err())
	default:
	}
	for _, want := range []string{"a", "b", "c"} {
		if m := recv(t, c); string(m.Data) != want {
			t.Fatalf("got %q, want %q", m.Data, want)
		}
	}
}

func TestReceiveBufferStopsTheReader(t *testing.T) {
	_, p := pipe(t, ws.Config{RecvBuffer: 1})
	// One message in the inbox, one held by the blocked reader: the third write
	// cannot complete until something is received, because nothing reads it.
	p.send(true, ws.OpBinary, "1")
	p.send(true, ws.OpBinary, "2")
	wrote := make(chan struct{})
	go func() { p.send(true, ws.OpBinary, "3"); close(wrote) }()
	select {
	case <-wrote:
		t.Fatal("the reader kept reading with a full buffer")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestWriteTimeoutIsAClientDisconnect(t *testing.T) {
	c, _ := pipe(t, ws.Config{WriteTimeout: 50 * time.Millisecond})
	// Nobody reads the other end of the pipe, so the write cannot complete.
	if err := c.Send(bg, ws.OpText, []byte("x")); err != nil {
		t.Fatal(err)
	}
	waitDead(t, c)
	if err := c.Send(bg, ws.OpText, []byte("y")); !errors.Is(err, ws.ErrClosed) {
		t.Fatalf("Send after the timeout = %v, want ErrClosed", err)
	}
}

func TestSendWaitsWhenTheQueueIsFull(t *testing.T) {
	c, p := pipe(t, ws.Config{SendQueue: 2})
	sent := 0
	for ; sent < 10; sent++ {
		ctx, cancel := context.WithTimeout(bg, 100*time.Millisecond)
		err := c.Send(ctx, ws.OpText, []byte("m"))
		cancel()
		if err != nil {
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Send: %v", err)
			}
			break
		}
	}
	// One frame in the blocked write and two in the queue; the next waits.
	if sent < 2 || sent > 3 {
		t.Fatalf("%d sends completed before one waited, want 2 or 3", sent)
	}
	for range sent { // The client reads: the handler may go on.
		p.read()
	}
	if err := c.Send(bg, ws.OpText, []byte("again")); err != nil {
		t.Fatal(err)
	}
	if _, b := p.read(); string(b) != "again" {
		t.Fatalf("got %q", b)
	}
}

func TestPingsAreSentOnTheIntervalAndAnswered(t *testing.T) {
	_, p := pipe(t, ws.Config{PingInterval: 20 * time.Millisecond})
	if op, _ := p.read(); op != ws.OpPing {
		t.Fatalf("opcode %d, want a Ping", op)
	}
	go p.send(true, ws.OpPing, "echo")
	for {
		op, b := p.read()
		if op == ws.OpPong {
			if string(b) != "echo" {
				t.Fatalf("Pong carried %q", b)
			}
			return
		}
	}
}

func TestCloseSendsQueuedMessagesThenCloseThenNothing(t *testing.T) {
	c, p := pipe(t, ws.Config{WriteTimeout: time.Second})
	_ = c.Send(bg, ws.OpText, []byte("one"))
	_ = c.Send(bg, ws.OpText, []byte("two"))
	closed := make(chan struct{})
	go func() { c.Close(1000, "OK"); close(closed) }()

	for _, want := range []string{"one", "two"} {
		if op, b := p.read(); op != ws.OpText || string(b) != want {
			t.Fatalf("got %d %q, want %q", op, b, want)
		}
	}
	p.expectClose(1000)
	if err := c.Send(bg, ws.OpText, []byte("late")); !errors.Is(err, ws.ErrClosed) {
		t.Fatalf("Send after Close = %v", err)
	}
	p.send(true, ws.OpClose, closeBody(1000))
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the client's Close")
	}
}

func TestCloseWaitsNoLongerThanTheWindow(t *testing.T) {
	c, p := pipe(t, ws.Config{WriteTimeout: 50 * time.Millisecond})
	closed := make(chan struct{})
	go func() { c.Close(4005, "NOT_FOUND"); close(closed) }()
	p.expectClose(4005) // And the client never answers.
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for a client that never answers")
	}
}

func TestAbortDropsWhatIsQueued(t *testing.T) {
	c, p := pipe(t, ws.Config{WriteTimeout: 5 * time.Second, SendQueue: 8})
	for range 5 {
		_ = c.Send(bg, ws.OpText, []byte("queued"))
	}
	go c.Abort(1003, "unsupported")
	// The writer is blocked on the first frame, which nobody reads yet; give the
	// Abort time to queue its Close behind it.
	time.Sleep(100 * time.Millisecond)
	// At most the frame already being written comes first.
	for i := 0; i < 2; i++ {
		op, payload := p.read()
		if op == ws.OpClose {
			if len(payload) < 2 || int(payload[0])<<8|int(payload[1]) != 1003 {
				t.Fatalf("close payload % x", payload)
			}
			return
		}
	}
	t.Fatal("the Close did not go ahead of the queue")
}

func TestAcceptKey(t *testing.T) {
	// The example of RFC 6455 1.3.
	if got := ws.AcceptKey("dGhlIHNhbXBsZSBub25jZQ=="); got != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
		t.Fatalf("AcceptKey = %q", got)
	}
}

func TestTokensJoinEveryLine(t *testing.T) {
	h := http.Header{"Connection": {"keep-alive, Upgrade", " ,x"}, "Upgrade": {"WebSocket"}}
	if got := ws.Tokens(h, "Connection"); len(got) != 3 || got[1] != "Upgrade" || got[2] != "x" {
		t.Fatalf("Tokens = %q", got)
	}
	if !ws.HasToken(h, "Connection", "upgrade") || !ws.IsUpgrade(h) || ws.HasToken(h, "Connection", "close") {
		t.Fatal("HasToken disagrees with the header")
	}
}

func TestUpgradeAnswers101WithOneProtocolAndNoExtensions(t *testing.T) {
	got := make(chan ws.Message, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nc, br, err := ws.Upgrade(w, r.Header.Get("Sec-WebSocket-Key"), "transcode.v1.json", time.Second)
		if err != nil {
			t.Error(err)
			return
		}
		c := ws.New(nc, br, ws.Config{WriteTimeout: time.Second})
		m, err := c.Recv(bg)
		if err != nil {
			t.Error(err)
		}
		got <- m
		c.Close(1000, "OK")
	}))
	defer srv.Close()

	nc, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	// The first frame is sent in the same write as the request, so it sits in the
	// server's read buffer when the connection is taken.
	req := "GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Extensions: permessage-deflate\r\nSec-WebSocket-Protocol: transcode.v1.json\r\n\r\n"
	_, _ = nc.Write(append([]byte(req), frameBytes(true, 0, 1, true, []byte("early"))...))

	br := bufio.NewReader(nc)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 101 || resp.Header.Get("Sec-WebSocket-Accept") != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" ||
		resp.Header.Get("Sec-WebSocket-Protocol") != "transcode.v1.json" ||
		resp.Header.Get("Sec-WebSocket-Extensions") != "" {
		t.Fatalf("response %d %v", resp.StatusCode, resp.Header)
	}
	select {
	case m := <-got:
		if string(m.Data) != "early" {
			t.Fatalf("got %q", m.Data)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the pipelined frame was lost")
	}
}

func TestUpgradeWithoutAHijackerIsRecoverable(t *testing.T) {
	rec := httptest.NewRecorder() // A recorder cannot be hijacked, as an HTTP/2 stream cannot.
	_, _, err := ws.Upgrade(rec, "k", "", 0)
	if !errors.Is(err, ws.ErrNotHijackable) || rec.Body.Len() != 0 {
		t.Fatalf("err = %v, body %q", err, rec.Body.String())
	}
}
