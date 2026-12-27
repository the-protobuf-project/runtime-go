package wire

import "testing"

// The check value of the standard is over the 9 ASCII bytes alone; CRC32 always
// has a prefix, so the check runs on the table that CRC32 is built on.
func TestCRCCheckValue(t *testing.T) {
	if got := crcOf([]byte("123456789")); got != 0xCBF43926 {
		t.Fatalf("check value = %08X, want CBF43926", got)
	}
}

func TestCRCPrefixIsInput(t *testing.T) {
	p := hx(t, "01 02 03")
	a, b := CRC32(Prefix(1, 2), p), CRC32(Prefix(2, 1), p)
	if a == b {
		t.Error("swapped nonces give the same CRC")
	}
	if want := crcOf(append([]byte{1, 0, 0, 0, 2, 0, 0, 0}, p...)); a != want {
		t.Errorf("CRC32 = %08X, want %08X over prefix then packet", a, want)
	}
}

func TestCRCExamples(t *testing.T) {
	tests := []struct {
		name           string
		sender, recver uint32
		packet         string
		want           uint32
	}{
		// spec.md X1, serial: B (A1B2C3D4) sends to A (11223344).
		{"X1 serial", 0xA1B2C3D4, 0x11223344, "10 10 07 20 08 CC 21 10 90 1C", 0x21C6D121},
		// spec.md X5: the first HELLO of X3, prefix of zeros.
		{"X5 hello", 0, 0, "00 11 44 33 22 11 00 00 00 00 F4 00 00 04 08 01 03 00", 0x3CEFF398},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := hx(t, tc.packet)
			if got := CRC32(Prefix(tc.sender, tc.recver), p); got != tc.want {
				t.Errorf("CRC32 = %08X, want %08X", got, tc.want)
			}
		})
	}
}

func TestPrefix(t *testing.T) {
	p := Prefix(0xA1B2C3D4, 0x11223344)
	same(t, "prefix", p[:], hx(t, "D4 C3 B2 A1 44 33 22 11"))
}

func TestTrailerRoundTrip(t *testing.T) {
	pre := Prefix(0xA1B2C3D4, 0x11223344)
	pkt := hx(t, "10 10 07 20 08 CC 21 10 90 1C")
	unit := AppendTrailer(nil, pre, pkt)
	same(t, "unit", unit, hx(t, "10 10 07 20 08 CC 21 10 90 1C 21 D1 C6 21"))
	got, ok := CheckTrailer(unit, pre)
	if !ok {
		t.Fatal("good trailer rejected")
	}
	same(t, "packet", got, pkt)
	if _, ok := CheckTrailer(unit, Prefix(0x11223344, 0xA1B2C3D4)); ok {
		t.Error("swapped prefix accepted: a reflected packet must fail")
	}
	unit[3] ^= 1
	if _, ok := CheckTrailer(unit, pre); ok {
		t.Error("damaged unit accepted")
	}
}

func TestTrailerShortUnit(t *testing.T) {
	for n := 0; n <= 4; n++ {
		if _, ok := CheckTrailer(make([]byte, n), Prefix(0, 0)); ok {
			t.Errorf("a unit of %d bytes is ok, want not ok (shorter than 5)", n)
		}
	}
}
