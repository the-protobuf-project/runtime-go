package peer

import (
	"fmt"
	"math"
	"strconv"
)

// lineError is a malformed command line: its text becomes the reason of "err REASON".
type lineError string

// Error returns the reason.
func (e lineError) Error() string { return string(e) }

const shownLimit = 40

// ascii replaces every byte outside printable ASCII with '?'.
func ascii(text string) string {
	b := []byte(text)
	for i, c := range b {
		if c < ' ' || c > '~' {
			b[i] = '?'
		}
	}
	return string(b)
}

// shown is a word as it may appear in a reason: printable ASCII, at most 40 characters.
func shown(word string) string {
	if len(word) > shownLimit {
		word = word[:shownLimit]
	}
	return ascii(word)
}

// words reads the words of one command line after its name from left to right
// (interop.md section 1). The first error sticks: later reads return zero values.
type words struct {
	w   []string
	i   int
	err error
}

func (a *words) fail(format string, args ...any) {
	if a.err == nil {
		a.err = lineError(fmt.Sprintf(format, args...))
	}
}

func (a *words) take() string {
	if a.i >= len(a.w) {
		a.fail("missing word")
		return ""
	}
	a.i++
	return a.w[a.i-1]
}

// more reports whether a word is left.
func (a *words) more() bool { return a.i < len(a.w) }

func (a *words) digits(limit uint64) uint64 {
	w := a.take()
	if a.err != nil {
		return 0
	}
	if w == "" {
		a.fail("bad number ''")
		return 0
	}
	for i := 0; i < len(w); i++ {
		if w[i] < '0' || w[i] > '9' {
			a.fail("bad number '%s'", shown(w))
			return 0
		}
	}
	v, err := strconv.ParseUint(w, 10, 64)
	if err != nil || v > limit {
		a.fail("number too large '%s'", shown(w))
		return 0
	}
	return v
}

// time reads a virtual time T: at most 2^63-1.
func (a *words) time() uint64 { return a.digits(math.MaxInt64) }

// u32 reads a number of at most 2^32-1.
func (a *words) u32() uint32 { return uint32(a.digits(math.MaxUint32)) }

// seed reads SEED: at most 2^64-1.
func (a *words) seed() uint64 { return a.digits(math.MaxUint64) }

// hex reads a HEX word: "-" is no bytes, either case is accepted.
func (a *words) hex() []byte {
	w := a.take()
	if a.err != nil || w == "-" {
		return nil
	}
	b, ok := decodeHex(w)
	if !ok {
		a.fail("bad hex '%s'", shown(w))
	}
	return b
}

// choice reads one of the given words and returns its index.
func (a *words) choice(choices ...string) int {
	w := a.take()
	if a.err != nil {
		return 0
	}
	for i, c := range choices {
		if w == c {
			return i
		}
	}
	a.fail("bad word '%s'", shown(w))
	return 0
}

const hexDigits = "0123456789abcdef"

// encodeHex writes bytes as lowercase hex, no bytes as "-".
func encodeHex(b []byte) string {
	if len(b) == 0 {
		return "-"
	}
	out := make([]byte, 2*len(b))
	for i, c := range b {
		out[2*i], out[2*i+1] = hexDigits[c>>4], hexDigits[c&15]
	}
	return string(out)
}

func nibble(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	}
	return -1
}

func decodeHex(w string) ([]byte, bool) {
	if len(w)%2 != 0 {
		return nil, false
	}
	b := make([]byte, len(w)/2)
	for i := range b {
		hi, lo := nibble(w[2*i]), nibble(w[2*i+1])
		if hi < 0 || lo < 0 {
			return nil, false
		}
		b[i] = byte(hi<<4 | lo)
	}
	return b, true
}
