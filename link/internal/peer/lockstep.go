package peer

import (
	"bufio"
	"fmt"
	"io"
	"strings"
)

// lockstep is one peer process of the lockstep profile: the banner, then one
// answer per line read, until quit or the end of the input.
type lockstep struct {
	ans  *answer
	exec *executor
}

func newLockstep(out io.Writer) *lockstep {
	ans := &answer{w: out}
	h := newHolder(ans.line)
	return &lockstep{ans: ans, exec: &executor{h: h, ans: ans}}
}

// handle answers one line; false after quit. A malformed line, and a core that
// panics, get "err REASON" and the peer stays alive.
func (l *lockstep) handle(line string) (more bool) {
	defer func() {
		if r := recover(); r != nil {
			l.ans.reject(fmt.Sprint("core: ", r))
			more = true
		}
	}()
	c, err := parseCommand(line)
	if err == nil {
		more, err = l.exec.run(c)
	}
	if err != nil {
		l.ans.reject(err.Error())
		return true
	}
	return more
}

// serve writes the banner and answers every line of in.
func (l *lockstep) serve(in io.Reader) {
	l.ans.banner()
	r := bufio.NewReader(in)
	for {
		line, err := r.ReadString('\n')
		if err != nil && line == "" {
			return
		}
		if !l.handle(strings.TrimSuffix(line, "\n")) || err != nil {
			return
		}
	}
}
