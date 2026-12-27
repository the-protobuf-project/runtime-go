package wire

import "testing"

func TestVarintRoundTrip(t *testing.T) {
	tests := []struct {
		v    uint32
		want string
	}{
		{0, "00"}, {32, "20"}, {127, "7F"}, {128, "80 01"}, {5000, "88 27"},
		{16383, "FF 7F"}, {16384, "80 80 01"}, {65534, "FE FF 03"}, {2097151, "FF FF 7F"},
		{0xFFFFFFFF, "FF FF FF FF 0F"},
	}
	for _, tc := range tests {
		got := AppendVarint(nil, tc.v)
		same(t, tc.want, got, hx(t, tc.want))
		v, n, tr, bad := ReadVarint(got, 5)
		if v != tc.v || n != len(got) || tr || bad {
			t.Errorf("%d: read %d, %d, %v, %v", tc.v, v, n, tr, bad)
		}
	}
}

func TestReadVarintErrors(t *testing.T) {
	tests := []struct {
		name       string
		in         string
		max        int
		truncated  bool
		bad        bool
		wantLength int
	}{
		{"empty", "-", 3, true, false, 0},
		{"cut after continuation", "80", 3, true, false, 1},
		{"cut before max", "FF FF", 3, true, false, 2},
		{"non-minimal 80 00", "80 00", 3, false, true, 2},
		{"non-minimal 3 bytes", "81 80 00", 3, false, true, 3},
		{"max with continuation", "FF FF FF", 3, false, true, 3},
		{"max with continuation, more bytes", "FF FF FF 01", 3, false, true, 3},
		{"one byte max, continuation", "80", 1, false, true, 1},
		{"five bytes, too big for u32", "FF FF FF FF 1F", 5, false, true, 5},
	}
	for _, tc := range tests {
		_, n, tr, bad := ReadVarint(hx(t, tc.in), tc.max)
		if tr != tc.truncated || bad != tc.bad || n != tc.wantLength {
			t.Errorf("%s: n=%d truncated=%v bad=%v, want n=%d %v %v", tc.name, n, tr, bad, tc.wantLength, tc.truncated, tc.bad)
		}
	}
}

func TestReadVarintIgnoresTail(t *testing.T) {
	v, n, _, _ := ReadVarint(hx(t, "88 27 AA BB"), 3)
	if v != 5000 || n != 2 {
		t.Errorf("v=%d n=%d", v, n)
	}
}
