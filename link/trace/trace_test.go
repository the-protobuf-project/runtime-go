package trace_test

import (
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// TestCodesAreTheNumbersOfTheDesign pins each code to the number and the name of
// docs/tracing-events.md section 2, which the Kotlin runtime uses too.
func TestCodesAreTheNumbersOfTheDesign(t *testing.T) {
	want := map[trace.Code]string{1: "SESSION_OPEN", 2: "SESSION_LOST", 3: "START", 4: "FIRST_OUT", 5: "RETX",
		6: "ACKED", 7: "IN", 8: "HANDLER_BEGIN", 9: "HANDLER_END", 10: "REPLY_QUEUED", 11: "DONE", 12: "PKT_OUT",
		13: "PKT_IN", 14: "PKT_DROP"}
	for code, name := range want {
		if code.String() != name {
			t.Errorf("code %d is %q, want %q", code, code.String(), name)
		}
	}
	if trace.Code(15).String() != "?" || trace.Code(0).String() != "NONE" {
		t.Error("an unknown code must say so")
	}
	if trace.Version != 1 {
		t.Error("trace_version is 1")
	}
}

func TestGroups(t *testing.T) {
	for _, c := range []struct {
		e    trace.Event
		want trace.Mask
	}{
		{trace.Event{Code: trace.SessionOpen}, trace.Session},
		{trace.Event{Code: trace.SessionLost}, trace.Session},
		{trace.Event{Code: trace.Start, Kind: 0}, trace.Calls},
		{trace.Event{Code: trace.Done, Kind: 3}, trace.Calls},
		{trace.Event{Code: trace.Start, Kind: 4}, trace.Items},
		{trace.Event{Code: trace.Acked, Kind: 8}, trace.Items},
		{trace.Event{Code: trace.PktIn, Kind: 1}, trace.Packets},
		{trace.Event{Code: trace.PktDrop}, trace.Packets},
	} {
		if got := c.e.Group(); got != c.want {
			t.Errorf("%v kind %d: group %d, want %d", c.e.Code, c.e.Kind, got, c.want)
		}
	}
	if trace.DefaultMask != trace.Session|trace.Calls || trace.AllMask != 15 {
		t.Error("the default mask is Session and Calls; all is 15")
	}
}

func TestNowIsPositiveAndMonotonic(t *testing.T) {
	a := trace.Now()
	b := trace.Now()
	if a <= 0 || b < a {
		t.Fatalf("%d then %d", a, b)
	}
}
