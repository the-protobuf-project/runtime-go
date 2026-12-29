package updates

import (
	"cmp"
	"fmt"
	"strconv"
	"strings"
)

// Version is the version of an image: four numbers, compared from left to right,
// the build last.
type Version struct {
	Major, Minor uint8
	Revision     uint16
	Build        uint32
}

// ParseVersion reads "major.minor.revision.build". Numbers left out at the end are 0.
func ParseVersion(s string) (Version, error) {
	parts := strings.Split(s, ".")
	bits := [4]int{8, 8, 16, 32}
	var n [4]uint64
	if len(parts) > len(n) {
		return Version{}, fmt.Errorf("updates: version %q has more than four numbers", s)
	}
	for i, p := range parts {
		v, err := strconv.ParseUint(p, 10, bits[i])
		if err != nil {
			return Version{}, fmt.Errorf("updates: version %q: %w", s, err)
		}
		n[i] = v
	}
	return Version{Major: uint8(n[0]), Minor: uint8(n[1]), Revision: uint16(n[2]), Build: uint32(n[3])}, nil
}

// Compare is -1 when v is older than o, 0 when they are equal and 1 when v is newer.
func (v Version) Compare(o Version) int {
	return cmp.Or(cmp.Compare(v.Major, o.Major), cmp.Compare(v.Minor, o.Minor),
		cmp.Compare(v.Revision, o.Revision), cmp.Compare(v.Build, o.Build))
}

// IsZero reports whether all four numbers are 0.
func (v Version) IsZero() bool { return v == Version{} }

// String is "major.minor.revision.build".
func (v Version) String() string {
	return fmt.Sprintf("%d.%d.%d.%d", v.Major, v.Minor, v.Revision, v.Build)
}

// MarshalText makes a Version a string in JSON.
func (v Version) MarshalText() ([]byte, error) { return []byte(v.String()), nil }

// UnmarshalText reads what MarshalText wrote.
func (v *Version) UnmarshalText(b []byte) error {
	p, err := ParseVersion(string(b))
	if err == nil {
		*v = p
	}
	return err
}
