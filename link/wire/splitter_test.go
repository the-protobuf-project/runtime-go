package wire

import (
	"bytes"
	"testing"
)

type got struct {
	content []byte
	drop    DropReason
}

// feedAll feeds chunks and returns what emit saw (contents copied).
func feedAll(s *Splitter, chunks ...[]byte) []got {
	var out []got
	for _, c := range chunks {
		s.Feed(c, func(content []byte, d DropReason) {
			out = append(out, got{append([]byte(nil), content...), d})
		})
	}
	return out
}

func TestSplitterX5(t *testing.T) {
	wire := hx(t, "00 01 06 11 44 33 22 11 01 01 01 02 F4 01 05 04 08 01 03 05 98 F3 EF 3C 00")
	s := NewSplitter(244, true)
	r := feedAll(s, wire)
	if len(r) != 2 || r[0].drop != DropEmptyFrame || r[1].drop != 0 {
		t.Fatalf("got %+v", r)
	}
	same(t, "content", r[1].content, hx(t, "00 11 44 33 22 11 00 00 00 00 F4 00 00 04 08 01 03 00 98 F3 EF 3C"))
}

func TestSplitterSplitInput(t *testing.T) {
	wire := hx(t, "0F 10 10 07 20 08 CC 21 10 90 1C 21 D1 C6 21 00")
	whole := feedAll(NewSplitter(244, true), wire)
	for cut := 0; cut <= len(wire); cut++ {
		r := feedAll(NewSplitter(244, true), wire[:cut], wire[cut:])
		if len(r) != 1 || r[0].drop != 0 || !bytes.Equal(r[0].content, whole[0].content) {
			t.Errorf("cut %d: %+v", cut, r)
		}
	}
	byByte := make([][]byte, 0, len(wire))
	for i := range wire {
		byByte = append(byByte, wire[i:i+1])
	}
	if r := feedAll(NewSplitter(244, true), byByte...); len(r) != 1 || r[0].drop != 0 {
		t.Errorf("one byte at a time: %+v", r)
	}
}

func TestSplitterDrops(t *testing.T) {
	s := NewSplitter(244, true)
	if s.MaxFrame() != 249 {
		t.Fatalf("Fmax = %d, want 249 (spec 4.4 example)", s.MaxFrame())
	}
	frame := func(n int) []byte { // a frame of n code bytes, no zero, then the delimiter
		b := bytes.Repeat([]byte{0x01}, n)
		return append(b, 0)
	}
	tests := []struct {
		name string
		in   []byte
		want DropReason
	}{
		{"empty frame", []byte{0}, DropEmptyFrame},
		{"frame 01", hx(t, "01 00"), DropEmptyFrame},
		{"cobs error", hx(t, "05 11 00"), DropCOBS},
		{"too long by one", frame(250), DropFrameTooLong},
		{"far too long", frame(5000), DropFrameTooLong},
		{"exactly Fmax decodes", frame(249), 0},
	}
	for _, tc := range tests {
		r := feedAll(s, tc.in)
		if len(r) != 1 || r[0].drop != tc.want {
			t.Errorf("%s: %+v, want drop %d", tc.name, r, tc.want)
		}
	}
	// resynchronise: garbage, then a good frame in the same chunk.
	r := feedAll(s, hx(t, "05 11 22 00 02 AA 00"))
	if len(r) != 2 || r[0].drop != DropCOBS || r[1].drop != 0 {
		t.Errorf("resync: %+v", r)
	}
	// Reset throws away a partial frame.
	feedAll(s, hx(t, "02 AA"))
	s.Reset()
	if r := feedAll(s, hx(t, "02 BB 00")); len(r) != 1 || !bytes.Equal(r[0].content, []byte{0xBB}) {
		t.Errorf("after Reset: %+v", r)
	}
}

func TestSplitterWithoutCRC(t *testing.T) {
	if f := NewSplitter(244, false).MaxFrame(); f != 245 {
		t.Errorf("Fmax without CRC = %d, want 245", f)
	}
	if f := NewSplitter(20, true).MaxFrame(); f != 25 {
		t.Errorf("Fmax(20+4) = %d, want 25", f)
	}
}
