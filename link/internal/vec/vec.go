package vec

import (
	"errors"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// txBuffer is the size of the buffer given to PollSend: the core needs only
// WireUnitSize, and the result does not depend on a larger one.
const txBuffer = 1 << 17

// Run builds a core for the case and runs its steps; the error names the file,
// the case and the step of the first check that failed. A case that cannot run
// returns a [*SkipError]: it needs security, or it reached a core function that
// has no body yet. A function case calls package wire and nothing else.
func Run(c Case) (err error) {
	if c.Fn != nil {
		if ferr := c.Fn(); ferr != nil {
			return fmt.Errorf("%s:%d: case %s: %w | '%s'", c.File, c.Line, c.Name, ferr, c.FnText)
		}
		return nil
	}
	x := &runCtx{buf: make([]byte, txBuffer), ignored: c.Ignored, nonces: defects[c.File+"/"+c.Name].nonces}
	cfg := c.Link.Config
	if c.Link.Security {
		sc, serr := x.security(&c.Link)
		if serr != nil {
			return fmt.Errorf("%s:%d: case %s: %w", c.File, c.Line, c.Name, serr)
		}
		cfg.Security = sc
	}
	defer func() {
		// the core is under test: whatever it panics with is a failed case
		if r := recover(); r != nil {
			err = fmt.Errorf("%s:%d: case %s: the core panicked: %v", c.File, c.Line, c.Name, r)
		}
	}()
	x.c, err = core.New(cfg, c.Link.Facts, x.nextNonce, x)
	if errors.Is(err, core.ErrNotImplemented) {
		return &SkipError{SkipNotImplemented}
	}
	if err != nil {
		return fmt.Errorf("%s:%d: case %s: core.New: %w", c.File, c.Line, c.Name, err)
	}
	for _, s := range c.Steps {
		if err := x.step(s); err != nil {
			return x.report(c, s, err)
		}
	}
	if err := x.requireEmpty(); err != nil {
		return fmt.Errorf("%s:%d: case %s: at the end of the case: %w", c.File, c.Line, c.Name, err)
	}
	return nil
}

// step runs one step: the record must be empty before a step that enters the
// core, and a failure raised inside a callback is the failure of the step.
func (x *runCtx) step(s Step) error {
	if s.Enter {
		if err := x.requireEmpty(); err != nil {
			return err
		}
	}
	err := s.run(x)
	if err == nil {
		err, x.cbErr = x.cbErr, nil
	}
	return err
}

func (x *runCtx) report(c Case, s Step, err error) error {
	if errors.Is(err, errNotImplemented) {
		return &SkipError{SkipNotImplemented}
	}
	line := s.Line
	if s.Macro != "" {
		line = s.RunLine
	}
	return fmt.Errorf("%s:%d: case %s: %w | step '%s' (%s)", c.File, line, c.Name, err, s.Text, s.Where())
}
