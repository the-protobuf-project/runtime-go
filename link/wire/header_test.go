package wire

import "testing"

func TestHeaderExamples(t *testing.T) {
	h, pl, ok := ParseHeader(KindRequest, hx(t, "21 01 00 88 27 08 D0 0F"))
	if !ok || h != (Header{ID: 33, CallID: 1, DeadlineMs: 5000}) {
		t.Errorf("REQUEST: %+v %v", h, ok)
	}
	same(t, "request payload", pl, hx(t, "08 D0 0F"))
	h, pl, ok = ParseHeader(KindReply, hx(t, "01 00 00 08 D0 0F"))
	if !ok || h.CallID != 1 || h.Status != 0 {
		t.Errorf("REPLY: %+v %v", h, ok)
	}
	same(t, "reply payload", pl, hx(t, "08 D0 0F"))
	h, pl, ok = ParseHeader(KindPublish, hx(t, "20 08 CC 21 10 90 1C"))
	if !ok || h.ID != 32 {
		t.Errorf("PUBLISH: %+v %v", h, ok)
	}
	same(t, "publish payload", pl, hx(t, "08 CC 21 10 90 1C"))
}

func TestHeaderRoundTrip(t *testing.T) {
	tests := []struct {
		kind uint8
		h    Header
		want string
	}{
		{KindPublish, Header{ID: 16383}, "FF 7F"},
		{KindRequest, Header{ID: 33, CallID: 1, DeadlineMs: 5000}, "21 01 00 88 27"},
		{KindRequest, Header{ID: 128, CallID: 65535, DeadlineMs: MaxDeadlineMs}, "80 01 FF FF FF FF 7F"},
		{KindReply, Header{CallID: 1, Status: 255}, "01 00 FF"},
		{KindCancel, Header{CallID: 258}, "02 01"},
		{KindItem, Header{CallID: 3}, "03 00"},
		{KindEnd, Header{CallID: 3}, "03 00"},
		{KindRItem, Header{CallID: 3}, "03 00"},
		{KindGrant, Header{CallID: 3, Limit: 200}, "03 00 C8"},
		{KindRGrant, Header{CallID: 3, Limit: 0}, "03 00 00"},
	}
	for _, tc := range tests {
		b := AppendHeader(nil, tc.kind, tc.h)
		same(t, tc.want, b, hx(t, tc.want))
		got, pl, ok := ParseHeader(tc.kind, b)
		if !ok || got != tc.h || len(pl) != 0 {
			t.Errorf("kind %d: %+v %v, want %+v", tc.kind, got, ok, tc.h)
		}
	}
}

func TestHeaderErrors(t *testing.T) {
	tests := []struct {
		name string
		kind uint8
		in   string
	}{
		{"publish empty", KindPublish, "-"},
		{"publish id 0", KindPublish, "00 01"},
		{"publish id 16384", KindPublish, "80 80 01"},
		{"publish id non-minimal", KindPublish, "A0 00"},
		{"publish id cut", KindPublish, "80"},
		{"request no call_id", KindRequest, "21 01"},
		{"request call_id 0", KindRequest, "21 00 00 05"},
		{"request deadline 0", KindRequest, "21 01 00 00"},
		{"request deadline missing", KindRequest, "21 01 00"},
		{"request deadline 4 bytes", KindRequest, "21 01 00 FF FF FF 01"},
		{"request deadline non-minimal", KindRequest, "21 01 00 85 00"},
		{"reply no status", KindReply, "01 00"},
		{"reply call_id 0", KindReply, "00 00 00"},
		{"cancel call_id 0", KindCancel, "00 00"},
		{"cancel cut", KindCancel, "01"},
		{"cancel with payload", KindCancel, "01 00 AA"},
		{"end with payload", KindEnd, "01 00 AA"},
		{"grant without limit", KindGrant, "01 00"},
		{"grant with payload", KindGrant, "01 00 04 AA"},
		{"rgrant with payload", KindRGrant, "01 00 04 AA"},
		{"item call_id 0", KindItem, "00 00 AA"},
		{"ritem cut", KindRItem, "01"},
		{"kind 9", 9, "01 00"},
		{"kind 15", 15, "01 00"},
	}
	for _, tc := range tests {
		if _, _, ok := ParseHeader(tc.kind, hx(t, tc.in)); ok {
			t.Errorf("%s: accepted", tc.name)
		}
	}
}

func TestHeaderPayloadsAllowed(t *testing.T) {
	for _, k := range []uint8{KindItem, KindRItem, KindReply} {
		_, pl, ok := ParseHeader(k, hx(t, "01 00 00 AA BB"))
		if !ok {
			t.Errorf("kind %d: payload refused", k)
		}
		if k != KindReply {
			same(t, "payload", pl, hx(t, "00 AA BB"))
		}
	}
	if !HasNoPayload(KindEnd) || HasNoPayload(KindItem) {
		t.Error("HasNoPayload")
	}
}
