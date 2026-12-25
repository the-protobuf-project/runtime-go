package transcode_test

// channels_flow_test.go checks credit, the shared buffer and turn-taking
// (protocol 6.5.4).

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode"
)

// sendN sends n messages in one go, as a handler of a call would.
func sendN(n int, release <-chan struct{}) funcs {
	return funcs{stream: func(_ *transcode.Call, s *transcode.Stream) error {
		if release != nil {
			<-release
		}
		for i := 0; i < n; i++ {
			if err := s.Send([]byte(fmt.Sprint(i))); err != nil {
				return err
			}
		}
		return nil
	}}
}

func TestTheHandlerSendsOnlyWhileTheClientHasGrantedCredit(t *testing.T) {
	srv := newChannelServer(t, full{sendN(5, nil)}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/watch", `"credit":2`)
	c.expect(`{"channel":1,"message":0}`)
	c.expect(`{"channel":1,"message":1}`)
	c.nothing(150 * time.Millisecond) // The send waits at zero.
	c.send(`{"channel":1,"credit":1}`)
	c.expect(`{"channel":1,"message":2}`)
	c.nothing(100 * time.Millisecond)
	c.send(`{"channel":1,"credit":2147483647}`)
	c.send(`{"channel":1,"credit":2147483647}`) // Added and capped, never overflowing.
	c.expect(`{"channel":1,"message":3}`)
	c.expect(`{"channel":1,"message":4}`)
	c.ok(1)
}

func TestTheDefaultCreditIs16(t *testing.T) {
	srv := newChannelServer(t, full{sendN(17, nil)}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/watch")
	for i := 0; i < 16; i++ {
		c.expect(fmt.Sprintf(`{"channel":1,"message":%d}`, i))
	}
	c.nothing(150 * time.Millisecond)
	c.send(`{"channel":1,"credit":1}`)
	c.expect(`{"channel":1,"message":16}`)
	c.ok(1)
}

func TestAStatusIsNeverHeldBackForCredit(t *testing.T) {
	srv := newChannelServer(t, full{funcs{stream: func(*transcode.Call, *transcode.Stream) error { return nil }}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/watch", `"credit":0`)
	c.ok(1)
}

func TestAWaitingSendEndsWithItsChannel(t *testing.T) {
	sent := make(chan error, 1)
	srv := newChannelServer(t, full{funcs{stream: func(_ *transcode.Call, s *transcode.Stream) error {
		sent <- s.Send([]byte("1"))
		return nil
	}}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/watch", `"credit":0`)
	c.nothing(100 * time.Millisecond)
	c.send(`{"channel":1,"cancel":{}}`)
	c.failure(1, "CANCELLED", "CANCELLED", 499)
	select {
	case err := <-sent:
		if err == nil {
			t.Fatal("a send without credit succeeded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the send still waits after the channel ended")
	}
}

func TestTheGatewayGrantsEightMoreForEightTaken(t *testing.T) {
	take := make(chan struct{})
	srv := newChannelServer(t, full{funcs{duplex: func(_ *transcode.Call, d *transcode.Duplex) error {
		for range take {
			if _, err := d.Recv(); err != nil {
				return err
			}
		}
		return nil
	}}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/chat/x")
	for i := 0; i < 16; i++ { // All the credit the client has, none taken yet.
		c.send(`{"channel":1,"message":%d}`, i)
	}
	c.nothing(100 * time.Millisecond)
	for i := 0; i < 7; i++ {
		take <- struct{}{}
	}
	c.nothing(100 * time.Millisecond) // Seven taken: nothing yet.
	take <- struct{}{}
	c.expect(`{"channel":1,"credit":8}`)
	for i := 0; i < 8; i++ {
		take <- struct{}{}
	}
	c.expect(`{"channel":1,"credit":8}`)
	for i := 0; i < 8; i++ { // 8 + 8 more are within what was granted: 16 left.
		c.send(`{"channel":1,"message":%d}`, i)
	}
	c.nothing(100 * time.Millisecond)
}

func TestAMessageBeyondTheCreditEndsTheChannel(t *testing.T) {
	srv := newChannelServer(t, full{funcs{duplex: func(_ *transcode.Call, d *transcode.Duplex) error {
		<-d.Context().Done()
		return d.Context().Err()
	}}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/chat/x")
	c.open(2, "/v1/chat/y")
	for i := 0; i < 17; i++ {
		c.send(`{"channel":1,"message":{}}`)
	}
	c.failure(1, "INVALID_ARGUMENT", "CREDIT_EXCEEDED", 422)
	c.send(`{"channel":2,"message":{}}`) // Channel 2 has its own credit.
	c.send(`{"channel":2,"cancel":{}}`)
	c.failure(2, "CANCELLED", "CANCELLED", 499)
}

func TestTheBufferIsOneBoundForTheWholeConnection(t *testing.T) {
	var release atomic.Bool
	gate := make(chan struct{})
	srv := newChannelServer(t, full{funcs{duplex: func(c *transcode.Call, d *transcode.Duplex) error {
		if c.Path["room"] == "echo" {
			return roomEcho(c, d)
		}
		<-gate // Takes nothing.
		release.Store(true)
		return nil
	}}}, transcode.WebSocketOptions{PingInterval: -1, IdleTimeout: -1, ChannelBuffer: 1000})
	c := srv.channels(t)
	big := repeat(600)
	c.open(1, "/v1/chat/hold")
	c.open(2, "/v1/chat/hold")
	c.send(`{"channel":1,"message":%s}`, big)
	c.send(`{"channel":2,"message":%s}`, big) // 600 + 600 is over 1000: this one ends.
	c.failure(2, "RESOURCE_EXHAUSTED", "BUFFER_FULL", 429)
	c.nothing(100 * time.Millisecond) // Channel 1 was not touched.

	// The channel that ended gave back what it held, and what it never got in did
	// not count: another has room for 600 again once channel 1 ends.
	c.send(`{"channel":1,"cancel":{}}`)
	c.failure(1, "CANCELLED", "CANCELLED", 499)
	c.open(3, "/v1/chat/echo")
	c.send(`{"channel":3,"message":%s}`, big)
	c.expect(`{"channel":3,"message":{"room":"echo","echo":` + big + `}}`)
	close(gate)
}

func TestBytesAreReleasedWhenAHandlerTakesThem(t *testing.T) {
	srv := newChannelServer(t, full{funcs{duplex: roomEcho}},
		transcode.WebSocketOptions{PingInterval: -1, IdleTimeout: -1, ChannelBuffer: 1000})
	c := srv.channels(t)
	c.open(1, "/v1/chat/echo", `"credit":1000`)
	big := repeat(600)
	for i := 0; i < 30; i++ { // 18000 bytes through a buffer of 1000.
		c.send(`{"channel":1,"message":%s}`, big)
		for {
			f := c.frame()
			if strings.Contains(f, "status") {
				t.Fatalf("the call ended: %s", f)
			}
			if strings.Contains(f, "echo") {
				break
			}
		}
	}
	c.send(`{"channel":1,"end":{}}`)
	c.ok(1)
}
