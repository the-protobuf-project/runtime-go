package apierr

import (
	"strings"
	"testing"
)

func TestChannelFailuresCarryTheirReasons(t *testing.T) {
	for _, c := range []struct {
		err    *Error
		code   Code
		reason string
	}{
		{MalformedChannelFrame("d", "m"), InvalidArgument, "MALFORMED_FRAME"},
		{MalformedChannelFrame("d", ""), InvalidArgument, "MALFORMED_FRAME"},
		{MetadataNotAllowed("host", "d", "m"), InvalidArgument, "METADATA_NOT_ALLOWED"},
		{CreditExceeded("d", "m"), InvalidArgument, "CREDIT_EXCEEDED"},
		{BufferFull("d", "m"), ResourceExhausted, "BUFFER_FULL"},
		{TooManyChannels("d"), ResourceExhausted, "TOO_MANY_CHANNELS"},
		{ChannelCancelled("d", "m"), Cancelled, "CANCELLED"},
	} {
		if c.err.Code != c.code {
			t.Errorf("%s: code %v", c.reason, c.err.Code)
		}
		if _, named := c.err.NamedHTTP(); named {
			t.Errorf("%s names an HTTP status of its own, which a channel resolves from the method", c.reason)
		}
		body, err := c.err.ObjectJSON()
		if err != nil || !strings.Contains(string(body), `"reason":"`+c.reason+`"`) {
			t.Errorf("%s: %s %v", c.reason, body, err)
		}
	}
	if body, _ := TooManyChannels("d").ObjectJSON(); strings.Contains(string(body), `"method"`) {
		t.Errorf("a failure before routing names a method: %s", body)
	}
}
