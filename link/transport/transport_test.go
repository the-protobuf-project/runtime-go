package transport_test

import (
	"errors"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func TestBitsOf(t *testing.T) {
	cases := []struct {
		f    transport.Facts
		want transport.Bits
	}{
		{transport.Facts{}, 0},
		{transport.Facts{Boundaries: true}, transport.Boundaries},
		{transport.Facts{Integrity: true, Ordered: true}, transport.Integrity | transport.Ordered},
		{transport.Facts{Boundaries: true, Integrity: true, Ordered: true, Reliable: true},
			transport.Boundaries | transport.Integrity | transport.Ordered | transport.Reliable},
		{transport.Facts{MTU: 244, Reliable: true}, transport.Reliable},
	}
	for _, c := range cases {
		if got := transport.BitsOf(c.f); got != c.want {
			t.Errorf("BitsOf(%+v) = %v, want %v", c.f, got, c.want)
		}
	}
}

func TestBitsString(t *testing.T) {
	cases := map[transport.Bits]string{
		0:                                      "none",
		transport.Boundaries:                   "boundaries",
		transport.Ordered | transport.Reliable: "ordered|reliable",
		transport.Bits(0x80):                   "unknown(0x80)",
	}
	for b, want := range cases {
		if got := b.String(); got != want {
			t.Errorf("Bits(%#x).String() = %q, want %q", uint8(b), got, want)
		}
	}
}

func TestCheck(t *testing.T) {
	udp := transport.Facts{MTU: 1400, Boundaries: true}
	line := transport.Facts{MTU: 128, Ordered: true}
	ble := transport.Facts{MTU: 244, Boundaries: true, Integrity: true, Ordered: true, Reliable: true}
	cases := []struct {
		name    string
		f       transport.Facts
		require transport.Bits
		missing transport.Bits
	}{
		{"nothing required", udp, 0, 0},
		{"ble has both", ble, transport.Ordered | transport.Reliable, 0},
		{"udp lacks reliable", udp, transport.Reliable, transport.Reliable},
		{"udp lacks both", udp, transport.Ordered | transport.Reliable, transport.Ordered | transport.Reliable},
		{"line is ordered", line, transport.Ordered, 0},
		{"line lacks reliable only", line, transport.Ordered | transport.Reliable, transport.Reliable},
		{"boundaries and integrity are never refused", transport.Facts{}, transport.Boundaries | transport.Integrity, 0},
	}
	for _, c := range cases {
		err := transport.Check(c.f, c.require)
		if c.missing == 0 {
			if err != nil {
				t.Errorf("%s: unexpected error %v", c.name, err)
			}
			continue
		}
		var me *transport.MissingError
		if !errors.As(err, &me) || me.Missing != c.missing {
			t.Errorf("%s: err = %v, want MissingError{%v}", c.name, err, c.missing)
			continue
		}
		if !errors.Is(err, core.ErrUnsupported) {
			t.Errorf("%s: %v does not wrap core.ErrUnsupported", c.name, err)
		}
	}
}

func TestMissingErrorNamesTheFacts(t *testing.T) {
	err := transport.Check(transport.Facts{}, transport.Reliable)
	if want := "link: transport lacks reliable"; err == nil || err.Error() != want {
		t.Fatalf("got %v, want %q", err, want)
	}
}
