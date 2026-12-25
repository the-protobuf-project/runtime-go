package ws

// utf8.go checks text as it arrives, so invalid text fails on the fragment that
// shows it and not after the whole message is in memory.

import "unicode/utf8"

// validPrefix returns how many leading bytes of b are whole, valid UTF-8, and
// false when b holds an invalid sequence.
//
// A sequence cut off by the end of b is not invalid unless final is set: the
// next fragment may complete it. The count then stops before it.
func validPrefix(b []byte, final bool) (int, bool) {
	i := 0
	for i < len(b) {
		if b[i] < utf8.RuneSelf {
			i++
			continue
		}
		r, size := utf8.DecodeRune(b[i:])
		if r == utf8.RuneError && size == 1 {
			if !final && !utf8.FullRune(b[i:]) {
				return i, true
			}
			return i, false
		}
		i += size
	}
	return i, true
}

// validTail reports whether s does not end in a cut-off rune, so a reason can be
// truncated on a boundary.
func validTail(s string) bool {
	_, ok := validPrefix([]byte(s), true)
	return ok
}
