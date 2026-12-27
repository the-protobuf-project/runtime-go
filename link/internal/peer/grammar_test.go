package peer

import (
	"bytes"
	"strings"
	"testing"
)

const initLine = "init A 40 1 4 200 2 3 4 256 17"

func TestParseInit(t *testing.T) {
	c, err := parseCommand(initLine)
	if err != nil || c.init != (initParams{0, 40, 1, 4, 200, 2, 3, 4, 256, 0, 17}) {
		t.Fatalf("%+v %v", c.init, err)
	}
	c, err = parseCommand("init B 24 3 4 200 2 3 4 256 18446744073709551615 4")
	if err != nil || c.init.role != 1 || c.init.seed != 1<<64-1 || c.init.streamWindow != 4 {
		t.Fatalf("%+v %v", c.init, err)
	}
}

func TestParseCommands(t *testing.T) {
	for line, want := range map[string]command{
		"up 1000":                       {name: "up", t: 1000},
		"poll 9223372036854775807":      {name: "poll", t: 1<<63 - 1},
		"set_mtu 10 24":                 {name: "set_mtu", t: 10, mtu: 24},
		"ping 11 65537":                 {name: "ping", t: 11, tag: 65537},
		"cancel 12 4294967295":          {name: "cancel", t: 12, tag: 4294967295},
		"publish 3 1 32 ack 65538 0A0b": {name: "publish", t: 3, channel: 1, id: 32, acked: true, tag: 65538, data: []byte{10, 11}},
		"publish 3 2 33 be 0 -":         {name: "publish", t: 3, channel: 2, id: 33, tag: 0},
		"call 4 2 40 5000 131073 ff":    {name: "call", t: 4, channel: 2, id: 40, deadlineMs: 5000, tag: 131073, data: []byte{255}},
		"reply 6 1 0 abcd":              {name: "reply", t: 6, call: 1, data: []byte{0xab, 0xcd}},
		"item 5 65538 0a0b":             {name: "item", t: 5, tag: 65538, data: []byte{10, 11}},
		"ritem 7 3 -":                   {name: "ritem", t: 7, call: 3},
		"consume 8 callee 3 1":          {name: "consume", t: 8, callee: true, call: 3, n: 1},
		"consume 8 caller 9 2\r":        {name: "consume", t: 8, call: 9, n: 2},
		"rx 5 00ff1a":                   {name: "rx", t: 5, data: []byte{0, 255, 0x1a}},
		"deadline":                      {name: "deadline"},
		"quit\r":                        {name: "quit"},
	} {
		got, err := parseCommand(line)
		if err != nil || got.name != want.name || got.t != want.t || got.tag != want.tag || got.channel != want.channel ||
			got.id != want.id || got.acked != want.acked || got.call != want.call || got.n != want.n ||
			got.callee != want.callee || got.mtu != want.mtu || got.deadlineMs != want.deadlineMs ||
			!bytes.Equal(got.data, want.data) {
			t.Errorf("%q: got %+v (%v), want %+v", line, got, err, want)
		}
	}
}

func TestHexRoundTrip(t *testing.T) {
	b := make([]byte, 256)
	for i := range b {
		b[i] = byte(i)
	}
	got, ok := decodeHex(encodeHex(b))
	if !ok || !bytes.Equal(got, b) || encodeHex(nil) != "-" || encodeHex([]byte{0, 255, 10}) != "00ff0a" {
		t.Fatal("hex")
	}
}

func TestOneTrailingCR(t *testing.T) {
	for _, bad := range strings.Split("tick 5\r\r;tick\r 5;ti\rck 5;\rtick 5;tick 5\r ;tick \r5;\r\r;quit\r\r;rx 1 0a\r0b;rx 1 0a\r\r;publish 1 1 32 ack\r 1 00", ";") {
		if _, err := parseCommand(bad); err == nil {
			t.Errorf("[%q] parsed", bad)
		}
	}
	c, err := parseCommand("rx 1 0a\r")
	if err != nil || !bytes.Equal(c.data, []byte{10}) {
		t.Fatal(c, err)
	}
}

func TestNonceSeries(t *testing.T) {
	if got := (&nonces{seed: 1}).next(); got != 0x7B1DCDAF {
		t.Fatalf("seed 1 role A: %#x", got)
	}
	a, b, other := &nonces{seed: 17}, &nonces{seed: 17}, &nonces{seed: 17, role: 1}
	for range 1000 {
		if v := a.next(); v == 0 || v != b.next() {
			t.Fatal("series")
		}
	}
	if (&nonces{seed: 17}).next() == other.next() {
		t.Fatal("roles must differ")
	}
}
