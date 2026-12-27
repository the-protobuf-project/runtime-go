package wire

import (
	"bytes"
	"testing"
)

// FuzzParse: Parse never panics, and a packet it accepts rebuilds to the same
// bytes when it is canonical (no trailing bytes, minimal fields).
func FuzzParse(f *testing.F) {
	for _, s := range []string{
		helloA, "12 21 00 21 01 00 88 27 08 D0 0F", "13 30 00 00 28 23 00 01", "13 30 00 0E 0E 0F",
		"21 30 00 0E", "20 20 00", "30 00 00 00 00 00", "11 10 00 80", "11 10 00 FF FF 03 01", "-",
	} {
		f.Add(hx(f, s))
	}
	vectorSeeds(f, func(b []byte) { f.Add(b) })
	f.Fuzz(func(t *testing.T, b []byte) {
		p, drop := Parse(b)
		if drop != 0 {
			return
		}
		var again []byte
		switch p.Type {
		case TypeData:
			again = AppendData(nil, p.Data)
			if !bytes.Equal(again, b) {
				t.Fatalf("data round trip: % X -> % X", b, again)
			}
		case TypeAck:
			again = AppendAck(nil, p.Ack)
			if !bytes.Equal(again, b[:len(again)]) {
				t.Fatalf("progress ack round trip: % X -> % X", b, again)
			}
		case TypeHello:
			again = AppendHello(nil, p.Hello)
			if !bytes.Equal(again[1:], b[1:len(again)]) {
				t.Fatalf("hello round trip: % X -> % X", b, again)
			}
		}
		if q, d := Parse(again); d != 0 || q.Type != p.Type {
			t.Fatalf("rebuilt packet does not parse: % X: %v", again, d)
		}
	})
}

// FuzzParseHeader: no panic; an accepted header rebuilds to the bytes it read.
func FuzzParseHeader(f *testing.F) {
	for k := uint8(0); k < 16; k++ {
		f.Add(k, []byte{0x21, 0x01, 0x00, 0x88, 0x27, 0x08})
	}
	f.Fuzz(func(t *testing.T, kind uint8, b []byte) {
		h, payload, ok := ParseHeader(kind&15, b)
		if !ok {
			return
		}
		head := AppendHeader(nil, kind&15, h)
		if !bytes.Equal(append(head, payload...), b) {
			t.Fatalf("header round trip: kind %d % X -> % X + % X", kind&15, b, head, payload)
		}
	})
}

// FuzzDecodeCOBS: no panic; a successful decode re-encodes to a frame that
// decodes to the same content, and AppendCOBS output always decodes back.
func FuzzDecodeCOBS(f *testing.F) {
	for _, s := range []string{"01", "01 01", "03 11 22 02 33", "02 00", "05 11", "FF 01 02", "-"} {
		f.Add(hx(f, s))
	}
	vectorSeeds(f, func(b []byte) { f.Add(b) })
	f.Fuzz(func(t *testing.T, b []byte) {
		dec, err := DecodeCOBS(nil, b)
		if err != nil {
			return
		}
		enc := AppendCOBS(nil, dec)
		if len(enc) > EncodedSize(len(dec)) || bytes.IndexByte(enc, 0) >= 0 {
			t.Fatalf("bad encoding of % X", dec)
		}
		back, err := DecodeCOBS(nil, enc)
		if err != nil || !bytes.Equal(back, dec) {
			t.Fatalf("round trip of % X failed: %v", dec, err)
		}
	})
}

// FuzzSplitter: no panic, and input cut at any point gives the same events as
// the whole input.
func FuzzSplitter(f *testing.F) {
	f.Add(hx(f, "00 0F 10 10 07 20 08 CC 21 10 90 1C 21 D1 C6 21 00 01 00 05 11 00"), uint8(7), uint8(60))
	f.Add(hx(f, "00 00 02 AA 00"), uint8(1), uint8(20))
	vectorSeeds(f, func(b []byte) { f.Add(b, uint8(len(b)/2), uint8(224)) })
	f.Fuzz(func(t *testing.T, b []byte, cut uint8, max uint8) {
		mp := 20 + int(max)
		whole := feedAll(NewSplitter(mp, true), b)
		c := int(cut) % (len(b) + 1)
		split := feedAll(NewSplitter(mp, true), b[:c], b[c:])
		if len(whole) != len(split) {
			t.Fatalf("whole %d events, split %d", len(whole), len(split))
		}
		for i := range whole {
			if whole[i].drop != split[i].drop || !bytes.Equal(whole[i].content, split[i].content) {
				t.Fatalf("event %d differs", i)
			}
			if whole[i].drop == 0 && len(whole[i].content) == 0 {
				t.Fatal("an accepted frame has no content")
			}
		}
	})
}
