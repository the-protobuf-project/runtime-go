package transcode_test

// channels_grant_test.go holds the last frame of a channel to be its status,
// also when the call ends while its handler is granting credit.

import (
	"fmt"
	"testing"

	"github.com/the-protobuf-project/runtime-go/transcode"
)

func TestNoCreditFollowsTheStatus(t *testing.T) {
	srv := newChannelServer(t, full{funcs{duplex: func(_ *transcode.Call, d *transcode.Duplex) error {
		for {
			if _, err := d.Recv(); err != nil {
				return err
			}
		}
	}}}, quiet)
	c := srv.channels(t)
	const calls = 200
	for n := 1; n <= calls; n++ {
		c.open(n, "/v1/chat/x")
		for range 8 { // The eighth taken is a grant, as the cancel arrives.
			c.send(`{"channel":%d,"message":1}`, n)
		}
		c.send(`{"channel":%d,"cancel":{}}`, n)
		for done := false; !done; {
			d := c.next()
			if d.Channel != n {
				t.Fatalf("%s of channel %d arrived after its status", fmt.Sprintf("%+v", d), d.Channel)
			}
			done = d.Status.Name != ""
		}
	}
}
