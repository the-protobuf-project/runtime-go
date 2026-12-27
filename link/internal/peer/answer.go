package peer

import (
	"io"
	"strconv"
	"strings"
)

const banner = "linkpeer 1"

// answer collects the lines of one answer and writes them whole, then flushes
// (interop.md sections 3 and 7). The writer is unbuffered: one Write per answer.
type answer struct {
	w       io.Writer
	pending strings.Builder
}

// line adds one line (an EVENT line or an answer line) to the answer being built.
func (a *answer) line(text string) { a.pending.WriteString(text + "\n") }

// flush writes the pending lines.
func (a *answer) flush() {
	_, _ = io.WriteString(a.w, a.pending.String())
	a.pending.Reset()
}

// banner writes the banner, the first line on stdout.
func (a *answer) banner() {
	a.line(banner)
	a.flush()
}

// finish ends the answer: the optional answer line, "rc N" and "ok".
func (a *answer) finish(rc int, extra string) {
	if extra != "" {
		a.line(extra)
	}
	a.line("rc " + strconv.Itoa(rc))
	a.line("ok")
	a.flush()
}

// reject answers a malformed command with the single line "err REASON"; the
// lines collected so far are dropped.
func (a *answer) reject(reason string) {
	a.pending.Reset()
	a.line("err " + ascii(reason))
	a.flush()
}
