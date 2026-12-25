package transcode_test

// channels_state_test.go holds the state frames of a channel to protocol 6.5.5.

import (
	"errors"
	"io"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode"
)

// echoAll answers each request with itself until the client's end.
func echoAll(_ *transcode.Call, d *transcode.Duplex) error {
	for {
		m, err := d.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := d.Send(m); err != nil {
			return err
		}
	}
}

func TestStatesOfACall(t *testing.T) {
	srv := newChannelServer(t, full{funcs{duplex: echoAll}}, quiet)
	c := srv.channels(t)
	c.states = true
	c.open(1, "/v1/chat/x")
	c.expect(`{"channel":1,"state":"open"}`)
	c.send(`{"channel":1,"message":1}`)
	c.send(`{"channel":1,"message":2}`)
	c.send(`{"channel":1,"end":{}}`)
	// Every message before the end was taken, and answered, before it is said.
	c.expect(`{"channel":1,"message":1}`)
	c.expect(`{"channel":1,"message":2}`)
	c.expect(`{"channel":1,"state":"half_closed"}`)
	c.ok(1)
}

func TestHalfClosedWaitsForTheHandlerAndNotForCredit(t *testing.T) {
	taken := make(chan struct{})
	srv := newChannelServer(t, full{funcs{duplex: func(call *transcode.Call, d *transcode.Duplex) error {
		<-taken
		return echoAll(call, d)
	}}}, quiet)
	c := srv.channels(t)
	c.states = true
	c.open(1, "/v1/chat/x", `"credit":0`)
	c.expect(`{"channel":1,"state":"open"}`)
	c.send(`{"channel":1,"end":{}}`)
	c.nothing(50 * time.Millisecond)
	close(taken)
	c.expect(`{"channel":1,"state":"half_closed"}`)
	c.ok(1)
}

func TestARefusedOpenHasNoState(t *testing.T) {
	c := newChannelServer(t, full{}, quiet).channels(t)
	c.states = true
	c.open(1, "/v1/nowhere")
	if d := c.next(); d.State != "" || d.Status.Name != "NOT_FOUND" {
		t.Fatalf("%+v", d)
	}
}

func TestNoStateFollowsTheStatus(t *testing.T) {
	srv := newChannelServer(t, full{funcs{duplex: echoAll}}, quiet)
	c := srv.channels(t)
	c.states = true
	for n := 1; n <= 200; n++ {
		c.open(n, "/v1/chat/x")
		c.send(`{"channel":%d,"end":{}}`, n)
		c.send(`{"channel":%d,"cancel":{}}`, n)
		for done := false; !done; {
			d := c.next()
			if d.Channel != n {
				t.Fatalf("%+v of channel %d arrived after its status", d, d.Channel)
			}
			done = d.Status.Name != ""
		}
	}
}
