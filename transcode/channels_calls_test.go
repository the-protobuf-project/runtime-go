package transcode_test

// channels_calls_test.go checks calls on channels: that they run side by side,
// end on their own, and behave as they do on a socket (protocol 6.5.2 to 6.5.5).

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode"
	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
)

// roomEcho echoes in the room "echo", fails on the message "fail" in the room
// "fail", and waits for the end of the call in any other.
func roomEcho(c *transcode.Call, d *transcode.Duplex) error {
	room := c.Path["room"]
	if room != "echo" && room != "fail" {
		<-d.Context().Done()
		return d.Context().Err()
	}
	for {
		body, err := d.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if room == "fail" && string(body) == `"fail"` {
			return apierr.New(apierr.NotFound, "no such thing")
		}
		if err := d.Send([]byte(fmt.Sprintf(`{"room":%q,"echo":%s}`, room, body))); err != nil {
			return err
		}
	}
}

func TestTwoCallsInterleaveOnOneConnection(t *testing.T) {
	srv := newChannelServer(t, full{funcs{duplex: roomEcho}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/chat/echo")
	c.open(2, "/v1/chat/echo")
	for i := 0; i < 3; i++ {
		c.send(`{"channel":1,"message":"a%d"}`, i)
		c.send(`{"channel":2,"message":"b%d"}`, i)
	}
	c.send(`{"channel":2,"end":{}}`)
	c.send(`{"channel":1,"end":{}}`)
	got, messages := c.statuses(2)
	for n, prefix := range map[int]string{1: "a", 2: "b"} {
		if got[n].Status.Code != 0 || len(messages[n]) != 3 {
			t.Fatalf("channel %d: %+v %v", n, got[n], messages[n])
		}
		for i, m := range messages[n] {
			if want := fmt.Sprintf(`{"room":"echo","echo":"%s%d"}`, prefix, i); m != want {
				t.Errorf("channel %d message %d: %s, want %s", n, i, m, want)
			}
		}
	}
}

func TestOneCallFailingDoesNotEndTheOther(t *testing.T) {
	srv := newChannelServer(t, full{funcs{duplex: roomEcho}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/chat/fail")
	c.open(2, "/v1/chat/echo")
	c.send(`{"channel":1,"message":"fail"}`)
	c.failure(1, "NOT_FOUND", "NOT_FOUND", 404)
	c.send(`{"channel":2,"message":"still here"}`)
	c.expect(`{"channel":2,"message":{"room":"echo","echo":"still here"}}`)
	c.send(`{"channel":2,"end":{}}`)
	c.ok(2)
	c.open(3, "/v1/chat/echo") // The connection is as good as new.
	c.send(`{"channel":3,"end":{}}`)
	c.ok(3)
}

func TestAClientStreamingCallAnswersOneMessageAfterEnd(t *testing.T) {
	srv := newChannelServer(t, full{funcs{duplex: func(c *transcode.Call, d *transcode.Duplex) error {
		n := 0
		for {
			if _, err := d.Recv(); err != nil {
				break
			}
			n++
		}
		return d.Send([]byte(fmt.Sprintf(`{"id":%q,"n":%d}`, c.Path["id"], n)))
	}}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/collect/x")
	for i := 0; i < 3; i++ {
		c.send(`{"channel":1,"message":{}}`)
	}
	c.send(`{"channel":1,"end":null}`) // The value of end is ignored.
	c.expect(`{"channel":1,"message":{"id":"x","n":3}}`)
	c.ok(1)
}

func TestAFrameAfterEndEndsOnlyThatChannel(t *testing.T) {
	srv := newChannelServer(t, full{funcs{duplex: roomEcho}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/chat/wait")
	c.open(2, "/v1/chat/wait")
	c.send(`{"channel":1,"end":{}}`)
	c.send(`{"channel":1,"message":{}}`)
	c.failure(1, "INVALID_ARGUMENT", "MESSAGE_AFTER_END", 422)
	c.send(`{"channel":2,"end":{}}`)
	c.send(`{"channel":2,"end":{}}`)
	c.failure(2, "INVALID_ARGUMENT", "MESSAGE_AFTER_END", 422)
}

// The status table of the fixture maps INVALID_ARGUMENT to 422, so a failure of
// a call that was routed has that as its error.code, as it would have as an HTTP
// response of the same method.
func TestServerStreamingRulesAreThoseOfASocket(t *testing.T) {
	started := make(chan struct{}, 4)
	srv := newChannelServer(t, full{blockUntilDone(started)}, quiet)
	c := srv.channels(t)

	c.open(1, "/v1/watchbody")
	c.send(`{"channel":1,"message":{}}`)
	<-started
	c.send(`{"channel":1,"message":{}}`)
	c.failure(1, "INVALID_ARGUMENT", "UNEXPECTED_MESSAGE", 422)

	c.open(2, "/v1/watchbody")
	c.send(`{"channel":2,"end":{}}`)
	c.failure(2, "INVALID_ARGUMENT", "MISSING_MESSAGE", 422)

	c.open(3, "/v1/watch")
	<-started // A rule without a body starts at once.
	c.send(`{"channel":3,"message":{}}`)
	c.failure(3, "INVALID_ARGUMENT", "UNEXPECTED_MESSAGE", 422)
}

func TestAPanicEndsOnlyItsChannel(t *testing.T) {
	srv := newChannelServer(t, full{funcs{
		stream: func(*transcode.Call, *transcode.Stream) error { panic("boom") },
		duplex: roomEcho,
	}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/chat/echo")
	c.open(2, "/v1/watch")
	d := c.next()
	if d.Channel != 2 || d.Status.Name != "INTERNAL" || d.Error.Code != 500 || strings.Contains(d.Error.Message, "boom") {
		t.Fatalf("%+v", d)
	}
	c.send(`{"channel":1,"message":1}`)
	c.expect(`{"channel":1,"message":{"room":"echo","echo":1}}`)
}

func TestAMessageIsBoundToTheUrlOfItsOwnChannel(t *testing.T) {
	seen := make(chan string, 4)
	srv := newChannelServer(t, full{funcs{duplex: func(c *transcode.Call, d *transcode.Duplex) error {
		seen <- c.Path["room"] + " " + c.Query.Get("k")
		return nil
	}}}, quiet)
	c := srv.channels(t)
	c.open(1, "/v1/chat/a%20b?k=v")
	c.open(2, "/v1/chat/c")
	c.statuses(2)
	got := []string{<-seen, <-seen}
	if (got[0] != "a b v" || got[1] != "c ") && (got[1] != "a b v" || got[0] != "c ") {
		t.Fatalf("%q", got)
	}
}

func TestTheCompletionPhaseRunsOncePerChannel(t *testing.T) {
	rec := newRecorder()
	srv := newChannelServer(t, full{funcs{
		stream: func(*transcode.Call, *transcode.Stream) error { return nil },
		duplex: roomEcho,
	}}, quiet, transcode.Use(rec))
	c := srv.channels(t)
	c.open(1, "/v1/watch")
	c.open(2, "/v1/chat/fail")
	c.send(`{"channel":2,"message":"fail"}`)
	c.statuses(2)
	failed := 0
	for _, o := range rec.waitComplete(t, 2) {
		if o.Err != nil {
			failed++
		}
	}
	if failed != 1 {
		t.Errorf("%d of the 2 outcomes were failures, want 1", failed)
	}
	c.nothing(100 * time.Millisecond) // And nothing ran a third time.
	if got := len(rec.outcomesSeen()); got != 2 {
		t.Errorf("%d completions for 2 channels", got)
	}
}
