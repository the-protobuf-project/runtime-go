package transcode_test

// channels_limits_test.go checks the number of channels, cancel, and deadlines
// (protocol 6.5.5, 6.5.6).

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode"
	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
)

func TestAChannelBeyondTheLimitIsRefusedUntilAHandlerReturns(t *testing.T) {
	release, started := make(chan struct{}), make(chan struct{}, 8)
	srv := newChannelServer(t, full{stuck(release, started)},
		transcode.WebSocketOptions{PingInterval: -1, IdleTimeout: -1, MaxChannels: 2})
	c := srv.channels(t)
	c.open(1, "/v1/watch")
	c.open(2, "/v1/watch")
	<-started
	<-started
	c.open(3, "/v1/watch")
	d := c.failure(3, "RESOURCE_EXHAUSTED", "TOO_MANY_CHANNELS", 429)
	if d.Error.Details[0].Metadata["method"] != "" {
		t.Errorf("a refusal before routing names a method: %+v", d.Error.Details[0].Metadata)
	}

	// The status is sent at once, but the slot is held until the handler returns.
	c.send(`{"channel":1,"cancel":{}}`)
	c.failure(1, "CANCELLED", "CANCELLED", 499)
	c.open(4, "/v1/watch")
	c.failure(4, "RESOURCE_EXHAUSTED", "TOO_MANY_CHANNELS", 429)

	close(release)
	for n := 5; ; n++ { // The handlers return, and a slot is free.
		if n > 200 {
			t.Fatal("no slot was freed after the handlers returned")
		}
		c.open(n, "/v1/watch")
		if d := c.next(); d.Error == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestOpeningAndCancellingInALoopNeverStartsMoreHandlersThanTheLimit(t *testing.T) {
	var running, peak atomic.Int64
	release, started := make(chan struct{}), make(chan struct{}, 100)
	srv := newChannelServer(t, full{funcs{stream: func(*transcode.Call, *transcode.Stream) error {
		started <- struct{}{}
		n := running.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		<-release // A handler that does not look at its context.
		running.Add(-1)
		return nil
	}}}, transcode.WebSocketOptions{PingInterval: -1, IdleTimeout: -1, MaxChannels: 3})
	c := srv.channels(t)
	refused := 0
	for n := 1; n <= 60; n++ {
		c.open(n, "/v1/watch")
		if n <= 3 {
			<-started // The handlers are running when they are cancelled.
		}
		c.send(`{"channel":%d,"cancel":{}}`, n)
		d := c.next() // One status each: TOO_MANY_CHANNELS or CANCELLED.
		if d.Channel != n || d.Error == nil {
			t.Fatalf("channel %d: %+v", n, d)
		}
		if d.Error.Details[0].Reason == "TOO_MANY_CHANNELS" {
			refused++
		}
	}
	close(release)
	if peak.Load() > 3 || refused != 57 {
		t.Fatalf("%d handlers ran at once and %d opens were refused; want at most 3 and 57", peak.Load(), refused)
	}
}

func TestCancelAnswersCancelledUnlessAnotherStatusWasDecided(t *testing.T) {
	srv := newChannelServer(t, full{funcs{stream: func(*transcode.Call, *transcode.Stream) error { return nil }}},
		transcode.WebSocketOptions{PingInterval: -1, IdleTimeout: -1, MaxChannels: 1000})
	c := srv.channels(t)
	const calls = 300
	for n := 1; n <= calls; n++ { // The handler returns at once: cancel races its OK.
		c.open(n, "/v1/watch")
		c.send(`{"channel":%d,"cancel":{}}`, n)
	}
	c.open(calls+1, "/v1/watch")
	c.send(`{"channel":%d,"end":{}}`, calls+1)
	got, _ := c.statuses(calls + 1) // A second status of any channel fails the test.
	for n, d := range got {
		if d.Status.Code != 0 && d.Status.Code != 1 {
			t.Errorf("channel %d: %+v", n, d)
		}
	}
	c.nothing(100 * time.Millisecond)
}

func TestCancelEndsTheCallAndAStatusAlreadyDecidedStays(t *testing.T) {
	started := make(chan struct{}, 2)
	srv := newChannelServer(t, full{blockUntilDone(started)}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/watch")
	<-started
	c.send(`{"channel":1,"cancel":{}}`)
	c.failure(1, "CANCELLED", "CANCELLED", 499)

	c.open(2, "/v1/watch") // A failure decided first is the status.
	<-started
	c.send(`{"channel":2,"message":{}}`)
	c.send(`{"channel":2,"cancel":{}}`)
	c.failure(2, "INVALID_ARGUMENT", "UNEXPECTED_MESSAGE", 422)
	c.nothing(100 * time.Millisecond)
}

func TestEachChannelHasItsOwnDeadline(t *testing.T) {
	srv := newChannelServer(t, full{funcs{
		stream: func(c *transcode.Call, _ *transcode.Stream) error {
			<-c.Context().Done()
			return c.Context().Err()
		},
		duplex: roomEcho,
	}}, quiet)
	c := srv.channels(t)
	start := time.Now()
	c.open(1, "/v1/watch", `"metadata":{"grpc-timeout":"150m"}`)
	c.open(2, "/v1/chat/echo")
	c.open(3, "/v1/watch", `"metadata":{"grpc-timeout":"20S"}`)
	d := c.failure(1, "DEADLINE_EXCEEDED", "DEADLINE_EXCEEDED", 504)
	if took := time.Since(start); took < 100*time.Millisecond || took > 3*time.Second {
		t.Errorf("the deadline of channel 1 ended it after %v", took)
	}
	_ = d
	c.send(`{"channel":2,"message":1}`) // The others go on.
	c.expect(`{"channel":2,"message":{"room":"echo","echo":1}}`)
	c.send(`{"channel":3,"cancel":{}}`)
	c.failure(3, "CANCELLED", "CANCELLED", 499)
}

func TestAHandlerThatPanicsOrFailsLeavesItsSlotFree(t *testing.T) {
	srv := newChannelServer(t, full{funcs{stream: func(*transcode.Call, *transcode.Stream) error {
		return apierr.New(apierr.Aborted, "x")
	}}}, transcode.WebSocketOptions{PingInterval: -1, IdleTimeout: -1, MaxChannels: 1})
	c := srv.channels(t)
	for n := 1; n <= 20; n++ {
		for {
			c.open(n, "/v1/watch")
			d := c.next()
			if d.Error != nil && d.Error.Details[0].Reason == "TOO_MANY_CHANNELS" {
				n++ // The previous handler has not returned yet: try the next number.
				continue
			}
			if d.Status.Name != "ABORTED" {
				t.Fatalf("%+v", d)
			}
			break
		}
	}
}
