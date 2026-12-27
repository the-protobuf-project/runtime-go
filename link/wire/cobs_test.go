package wire

import (
	"bytes"
	"errors"
	"testing"
)

// seqBytes returns the bytes first, first+1, ... of length n (wrapping at 256).
func seqBytes(first, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(first + i)
	}
	return b
}

func TestCOBSTable(t *testing.T) {
	tests := []struct{ in, want string }{
		{"-", "01"},
		{"00", "01 01"},
		{"00 00", "01 01 01"},
		{"00 11 00", "01 02 11 01"},
		{"11 22 00 33", "03 11 22 02 33"},
		{"11 22 33 44", "05 11 22 33 44"},
		{"11 00 00 00", "02 11 01 01 01"},
	}
	for _, tc := range tests {
		in, want := hx(t, tc.in), hx(t, tc.want)
		same(t, "encode "+tc.in, AppendCOBS(nil, in), want)
		got, err := DecodeCOBS(nil, want)
		if err != nil {
			t.Errorf("decode % X: %v", want, err)
		}
		same(t, "decode "+tc.want, got, in)
	}
}

func TestCOBSLongRuns(t *testing.T) {
	r254 := seqBytes(1, 254)
	want254 := append([]byte{0xFF}, r254...)
	same(t, "254 bytes", AppendCOBS(nil, r254), want254)
	r255 := seqBytes(1, 255)
	want255 := append(append([]byte{0xFF}, r255[:254]...), 0x02, 0xFF)
	same(t, "255 bytes", AppendCOBS(nil, r255), want255)
	for _, n := range []int{0, 1, 253, 254, 255, 508, 509, 1000} {
		in := bytes.Repeat([]byte{7}, n)
		enc := AppendCOBS(nil, in)
		if len(enc) != EncodedSize(n) {
			t.Errorf("n=%d: encoded %d bytes, EncodedSize says %d", n, len(enc), EncodedSize(n))
		}
		if bytes.IndexByte(enc, 0) >= 0 {
			t.Errorf("n=%d: encoding has a zero byte", n)
		}
		if dec, err := DecodeCOBS(nil, enc); err != nil || !bytes.Equal(dec, in) {
			t.Errorf("n=%d: round trip failed: %v", n, err)
		}
	}
}

func TestCOBSErrors(t *testing.T) {
	for _, s := range []string{"00", "02 00", "03 11 00", "03 00 11", "05 11 22", "01 00 01"} {
		in := hx(t, s)
		dst := []byte{9}
		got, err := DecodeCOBS(dst, in)
		if !errors.Is(err, ErrCOBS) {
			t.Errorf("% X: err = %v, want ErrCOBS", in, err)
		}
		same(t, "dst after error", got, []byte{9})
	}
	if got, err := DecodeCOBS(nil, nil); err != nil || len(got) != 0 {
		t.Errorf("empty input: %v, %v", got, err)
	}
	if got, err := DecodeCOBS(nil, []byte{1}); err != nil || len(got) != 0 {
		t.Errorf("frame 01 must decode to zero bytes: %v, %v", got, err)
	}
}

func TestCOBSNonCanonical(t *testing.T) {
	// 257 bytes of 01 as 255 data bytes of a code FF block then 03 01 01 is canonical; this is not.
	got, err := DecodeCOBS(nil, hx(t, "02 11 02 22"))
	if err != nil {
		t.Fatal(err)
	}
	same(t, "non-canonical", got, hx(t, "11 00 22"))
}

func TestFrameExamples(t *testing.T) {
	x1 := hx(t, "10 10 07 20 08 CC 21 10 90 1C 21 D1 C6 21")
	same(t, "X1 frame", AppendFrame(nil, x1, false), hx(t, "0F 10 10 07 20 08 CC 21 10 90 1C 21 D1 C6 21 00"))
	same(t, "X1 lead", AppendFrame(nil, x1, true), hx(t, "00 0F 10 10 07 20 08 CC 21 10 90 1C 21 D1 C6 21 00"))
	x5 := hx(t, "00 11 44 33 22 11 00 00 00 00 F4 00 00 04 08 01 03 00 98 F3 EF 3C")
	same(t, "X5 frame", AppendFrame(nil, x5, false),
		hx(t, "01 06 11 44 33 22 11 01 01 01 02 F4 01 05 04 08 01 03 05 98 F3 EF 3C 00"))
}
