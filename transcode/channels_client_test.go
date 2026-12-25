package transcode_test

// channels_client_test.go reads what a connection of channels sends.

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"time"
)

// status is the status frame of a channel, decoded.
type channelStatus struct {
	Channel int
	Status  struct {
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
	Message  json.RawMessage
	Credit   int
	State    string
}

// next decodes the next frame.
func (c *conn) next() channelStatus {
	c.t.Helper()
	raw := c.frame()
	var d channelStatus
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		c.t.Fatalf("frame %q: %v", raw, err)
	}
	return d
}

// failure requires the next frame to be the status of channel n with a failure,
// and returns it.
func (c *conn) failure(n int, name, reason string, http int) channelStatus {
	c.t.Helper()
	raw := c.frame()
	var d channelStatus
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		c.t.Fatalf("frame %q: %v", raw, err)
	}
	if d.Channel != n || d.Status.Name != name || d.Error == nil || d.Error.Status != name ||
		len(d.Error.Details) == 0 || d.Error.Details[0].Reason != reason || d.Error.Code != http {
		c.t.Fatalf("frame %s, want channel %d %s %s with error.code %d", raw, n, name, reason, http)
	}
	return d
}

// ok requires the next frame to be the OK status of channel n.
func (c *conn) ok(n int) {
	c.t.Helper()
	c.expect(fmt.Sprintf(`{"channel":%d,"status":{"code":0,"name":"OK"}}`, n))
}

// nothing requires that no frame arrives for d.
func (c *conn) nothing(d time.Duration) {
	c.t.Helper()
	var err error
	for until := time.Now().Add(d); ; {
		_ = c.nc.SetReadDeadline(until)
		if _, err = c.br.Peek(1); err != nil {
			break
		}
		op, p := c.read()
		if op != 1 || !c.passes(p) {
			c.t.Fatalf("opcode %d %q arrived within %v", op, p, d)
		}
	}
	var timeout net.Error
	if !errors.As(err, &timeout) || !timeout.Timeout() {
		c.t.Fatalf("a frame arrived, or the connection ended, within %v: %v", d, err)
	}
}

// statuses reads frames until n statuses have arrived and returns them by
// channel, with the messages that came before them; a second status of a
// channel fails the test.
func (c *conn) statuses(n int) (map[int]channelStatus, map[int][]string) {
	c.t.Helper()
	got, messages := map[int]channelStatus{}, map[int][]string{}
	for len(got) < n {
		raw := c.frame()
		var d channelStatus
		if err := json.Unmarshal([]byte(raw), &d); err != nil {
			c.t.Fatalf("frame %q: %v", raw, err)
		}
		switch {
		case d.Message != nil:
			messages[d.Channel] = append(messages[d.Channel], string(d.Message))
		case d.Status.Name != "":
			if _, again := got[d.Channel]; again {
				c.t.Fatalf("a second status of channel %d: %s", d.Channel, raw)
			}
			got[d.Channel] = d
		}
	}
	return got, messages
}
