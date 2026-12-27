package vec

import (
	"fmt"
	"strconv"
	"strings"
)

// hexBytes reads a byte string: an even number of upper-case hex digits, or "-".
func hexBytes(s string) ([]byte, error) {
	if s == "-" {
		return []byte{}, nil
	}
	if len(s)%2 != 0 {
		return nil, fmt.Errorf("not a byte string (odd length): %q", s)
	}
	b := make([]byte, len(s)/2)
	for i := range b {
		hi, lo := nibble(s[2*i]), nibble(s[2*i+1])
		if hi < 0 || lo < 0 {
			return nil, fmt.Errorf("not a byte string (upper-case hex digits only): %q", s)
		}
		b[i] = byte(hi<<4 | lo)
	}
	return b, nil
}

func nibble(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	}
	return -1
}

// u64 reads a decimal number that fits 64 bits.
func u64(s string) (uint64, error) {
	if s == "" || strings.Trim(s, "0123456789") != "" {
		return 0, fmt.Errorf("not a decimal number: %q", s)
	}
	return strconv.ParseUint(s, 10, 64)
}

// num reads a decimal number that fits an int32.
func num(s string) (int, error) {
	v, err := u64(s)
	if err == nil && v > 1<<31-1 {
		err = fmt.Errorf("too large: %q", s)
	}
	return int(v), err
}

// hex32 reads a nonce, digest or crc: 8 upper-case hex digits.
func hex32(s string) (uint32, error) {
	if len(s) != 8 || strings.Trim(s, "0123456789ABCDEF") != "" {
		return 0, fmt.Errorf("not 8 upper-case hex digits: %q", s)
	}
	v, err := strconv.ParseUint(s, 16, 32)
	return uint32(v), err
}

// flag reads 0 or 1.
func flag(s string) (bool, error) {
	switch s {
	case "0":
		return false, nil
	case "1":
		return true, nil
	}
	return false, fmt.Errorf("expected 0 or 1: %q", s)
}

// args holds the key=value arguments of a line; done fails on an unused key.
type args struct {
	m    map[string]string
	errs []string
}

// keyValues parses tokens as key=value; a key twice is an error.
func keyValues(tokens []string) (*args, error) {
	a := &args{m: map[string]string{}}
	for _, t := range tokens {
		k, v, ok := strings.Cut(t, "=")
		if !ok || k == "" {
			return nil, fmt.Errorf("expected key=value, found %q", t)
		}
		if _, dup := a.m[k]; dup {
			return nil, fmt.Errorf("key %q twice", k)
		}
		a.m[k] = v
	}
	return a, nil
}

// opt returns the value of a key that may be absent and removes it.
func (a *args) opt(k string) (string, bool) {
	v, ok := a.m[k]
	delete(a.m, k)
	return v, ok
}

// need returns the value of a key that must be there.
func (a *args) need(k string) string {
	v, ok := a.opt(k)
	if !ok {
		a.errs = append(a.errs, "missing key "+k)
	}
	return v
}

// done returns an error for a missing or an unknown key.
func (a *args) done() error {
	for k := range a.m {
		a.errs = append(a.errs, "unknown key "+k)
	}
	if len(a.errs) > 0 {
		return fmt.Errorf("%s", strings.Join(a.errs, "; "))
	}
	return nil
}

// splitArrow cuts tokens at "->": what is in front and what follows.
func splitArrow(t []string) (front, back []string, ok bool) {
	for i, s := range t {
		if s == "->" {
			return t[:i], t[i+1:], true
		}
	}
	return t, nil, false
}

// show prints bytes as hex, cut after 48 bytes.
func show(b []byte) string {
	if len(b) == 0 {
		return "-"
	}
	if len(b) > 48 {
		return fmt.Sprintf("%X...[%d bytes]", b[:48], len(b))
	}
	return fmt.Sprintf("%X", b)
}

// explain says how two byte strings differ.
func explain(want, got []byte) string {
	at := -1
	for i := 0; i < len(want) && i < len(got); i++ {
		if want[i] != got[i] {
			at = i
			break
		}
	}
	s := fmt.Sprintf("expected %s (%d bytes), got %s (%d bytes)", show(want), len(want), show(got), len(got))
	if at >= 0 {
		s += fmt.Sprintf("; first difference at byte %d (expected %02X, got %02X)", at, want[at], got[at])
	}
	return s
}
