package route

import "testing"

func TestTheChannelEndpointIsOffUnlessNamed(t *testing.T) {
	table := NewTable(nil, nil)
	if table.Channels() != "" {
		t.Fatalf("%q", table.Channels())
	}
	if table.WithChannels("/v1/channels") != table || table.Channels() != "/v1/channels" {
		t.Fatalf("%q", table.Channels())
	}
	if table.WithChannels("").Channels() != "" {
		t.Fatal("an empty path turns the endpoint off")
	}
}
