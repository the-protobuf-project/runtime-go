package wire

import "testing"

// helloA is the first HELLO of X3 (spec.md section 16).
const helloA = "00 11 44 33 22 11 00 00 00 00 F4 00 00 04 08 01 03 00"

func TestParseExamples(t *testing.T) {
	p, drop := Parse(hx(t, helloA))
	want := Hello{Versions: 0x11, MyNonce: 0x11223344, MaxPacket: 244, MaxMessage: 1024, FragWindow: 8, Capabilities: 1, NamesCount: 3}
	if drop != 0 || p.Type != TypeHello || p.Hello != want {
		t.Errorf("HELLO: %+v, %v", p, drop)
	}
	p, drop = Parse(hx(t, "12 21 00 21 01 00 88 27 08 D0 0F")) // X2 REQUEST
	if drop != 0 || p.Type != TypeData || !p.Data.AckReq || p.Data.Frag || p.Data.Channel != 2 || p.Data.Kind != 1 {
		t.Errorf("REQUEST: %+v, %v", p, drop)
	}
	same(t, "request body", p.Data.Body, hx(t, "21 01 00 88 27 08 D0 0F"))
	p, drop = Parse(hx(t, "13 30 00 00 28 23 00 01 02")) // X4 packet 1
	if d := p.Data; drop != 0 || !d.Frag || d.Offset != 0 || d.TotalLen != 40 || d.Channel != 3 {
		t.Errorf("first fragment: %+v, %v", p, drop)
	}
	same(t, "first body", p.Data.Body, hx(t, "23 00 01 02"))
	p, drop = Parse(hx(t, "13 30 00 0E 0E 0F")) // X4 packet 2 (shortened)
	if d := p.Data; drop != 0 || d.Offset != 14 || d.TotalLen != 0 {
		t.Errorf("continuation: %+v, %v", p, drop)
	}
	same(t, "cont body", p.Data.Body, hx(t, "0E 0F"))
	p, drop = Parse(hx(t, "21 30 00 0E")) // X4 progress ACK
	if a := p.Ack; drop != 0 || !a.Progress || a.Channel != 3 || a.Seq != 0 || a.Offset != 14 {
		t.Errorf("progress ACK: %+v, %v", p, drop)
	}
	p, drop = Parse(hx(t, "20 20 00")) // X2 final ACK
	if a := p.Ack; drop != 0 || a.Progress || a.Channel != 2 || a.Status != 0 {
		t.Errorf("final ACK: %+v, %v", p, drop)
	}
}

func TestParseDrops(t *testing.T) {
	long := helloA + " 01 02 03"
	tests := []struct {
		name string
		in   string
		want DropReason
	}{
		{"empty", "-", DropEmptyFrame},
		{"format 1 with type HELLO", "40 11", DropBadFormat},
		{"format before type", "F0", DropBadFormat},
		{"sealed is a wrong type", "30 00 00 00 00 00", DropBadType},
		{"data reserved flag 2", "14 10 00", DropReservedFlag},
		{"data reserved flag 3", "18 10 00", DropReservedFlag},
		{"reserved before truncated", "14", DropReservedFlag},
		{"data one byte", "10", DropTruncated},
		{"data two bytes", "10 10", DropTruncated},
		{"frag without offset", "11 10 00", DropTruncated},
		{"first fragment without total_len", "11 10 00 00", DropTruncated},
		{"offset cut inside varint", "11 10 00 80", DropTruncated},
		{"offset non-minimal", "11 10 00 80 00 05", DropBadVarint},
		{"offset 65535 out of range", "11 10 00 FF FF 03 01", DropBadVarint},
		{"offset 3 bytes with continuation", "11 10 00 FF FF FF", DropBadVarint},
		{"total_len 0", "11 10 00 00 00 01", DropBadVarint},
		{"total_len 65536", "11 10 00 00 80 80 04", DropBadVarint},
		{"continuation without payload", "11 10 00 0E", DropBadFragment},
		{"ack reserved flag", "22 10 00", DropReservedFlag},
		{"ack truncated", "20 10", DropTruncated},
		{"progress ack status nibble", "21 11 00 05", DropReservedFlag},
		{"progress ack without offset", "21 10 00", DropTruncated},
		{"progress ack offset 0", "21 10 00 00", DropBadVarint},
		{"progress ack offset 65535", "21 10 00 FF FF 03", DropBadVarint},
		{"hello truncated", "00 11 44 33 22 11 00 00 00 00 F4 00 00 04 08 01 03", DropTruncated},
		{"hello version lowest 0", "00 10 44 33 22 11 00 00 00 00 F4 00 00 04 08 01 03 00", DropBadHello},
		{"hello lowest above highest", "00 12 44 33 22 11 00 00 00 00 F4 00 00 04 08 01 03 00", DropBadHello},
		{"hello nonce 0", "00 11 00 00 00 00 00 00 00 00 F4 00 00 04 08 01 03 00", DropBadHello},
		{"hello max_packet 19", "00 11 44 33 22 11 00 00 00 00 13 00 00 04 08 01 03 00", DropBadHello},
		{"hello max_message 0", "00 11 44 33 22 11 00 00 00 00 F4 00 00 00 08 01 03 00", DropBadHello},
		{"hello frag_window 0", "00 11 44 33 22 11 00 00 00 00 F4 00 00 04 00 01 03 00", DropBadHello},
		{"hello names 12257", "00 11 44 33 22 11 00 00 00 00 F4 00 00 04 08 01 E1 2F", DropBadHello},
	}
	for _, tc := range tests {
		if _, got := Parse(hx(t, tc.in)); got != tc.want {
			t.Errorf("%s: drop %d, want %d", tc.name, got, tc.want)
		}
	}
	for _, s := range []string{long, "03 11 44 33 22 11 00 00 00 00 F4 00 00 04 08 01 03 00", "20 20 00 FF FF"} {
		if _, got := Parse(hx(t, s)); got != 0 {
			t.Errorf("%s: dropped %d, want accepted (extra bytes or HELLO flags 3-1)", s, got)
		}
	}
	if _, got := Parse(hx(t, "28 F0 00")); got != DropReservedFlag {
		t.Errorf("ack flag 3: %d", got)
	}
	if _, got := Parse(hx(t, "2F F0 00")); got != DropReservedFlag {
		t.Errorf("ack flags: %d", got)
	}
	if p, got := Parse(hx(t, "20 F8 00")); got != 0 || p.Ack.Status != 8 || p.Ack.Channel != 15 {
		t.Errorf("final ACK status 8 must parse: %+v %d", p, got)
	}
}

func TestBuildRoundTrip(t *testing.T) {
	h, _ := Parse(hx(t, helloA))
	same(t, "hello", AppendHello(nil, h.Hello), hx(t, helloA))
	e := h.Hello
	e.Echo, e.EchoNonce = true, 0xA1B2C3D4
	same(t, "hello E", AppendHello(nil, e), hx(t, "01 11 44 33 22 11 D4 C3 B2 A1 F4 00 00 04 08 01 03 00"))
	d := Data{Frag: true, AckReq: true, Channel: 3, Kind: 0, Seq: 0, Offset: 0, TotalLen: 40, Body: hx(t, "23 00 01")}
	same(t, "frag 1", AppendData(nil, d), hx(t, "13 30 00 00 28 23 00 01"))
	d = Data{Frag: true, AckReq: true, Channel: 3, Seq: 0, Offset: 30, Body: hx(t, "1E 1F")}
	same(t, "frag 3", AppendData(nil, d), hx(t, "13 30 00 1E 1E 1F"))
	d = Data{Channel: 1, Seq: 7, Body: hx(t, "20 08 CC 21 10 90 1C")}
	same(t, "X1", AppendData(nil, d), hx(t, "10 10 07 20 08 CC 21 10 90 1C"))
	same(t, "ack", AppendAck(nil, Ack{Channel: 2}), hx(t, "20 20 00"))
	same(t, "ack 4", AppendAck(nil, Ack{Channel: 3, Status: 4, Seq: 9}), hx(t, "20 34 09"))
	same(t, "progress", AppendAck(nil, Ack{Progress: true, Channel: 3, Offset: 14}), hx(t, "21 30 00 0E"))
}
