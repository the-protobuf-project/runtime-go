package vec

import (
	"errors"
	"fmt"
)

// Case is one case of a vector file: a link case (Steps) or a function case
// (Fn).
type Case struct {
	File, Name string
	Line       int    // the line of the case line
	Ref        string // the informative ref text
	Link       LinkSpec
	Ignored    map[string]bool // events that are not recorded
	Steps      []Step
	Fn         func() error // set for a function case: runs it, nil when it passes
	FnText     string       // the function line, for messages
}

// Step is one step of a case, with its place in the file.
type Step struct {
	Line    int    // line of the step; for a macro step the line inside the macro
	Text    string // the line without comment
	Macro   string // the macro that inserted it, or ""
	RunLine int    // the line of the run line that inserted it
	Enter   bool   // the step enters the core: the record of callbacks must be empty before it
	run     func(*runCtx) error
}

// Where describes the place of a step in words.
func (s Step) Where() string {
	if s.Macro == "" {
		return fmt.Sprintf("line %d", s.Line)
	}
	return fmt.Sprintf("line %d, inserted by run %s at line %d", s.Line, s.Macro, s.RunLine)
}

// ParseError is a syntax error in a vector file; it names file and line.
type ParseError struct {
	File string
	Line int
	Msg  string
}

// Error returns "FILE:LINE: message".
func (e *ParseError) Error() string { return fmt.Sprintf("%s:%d: %s", e.File, e.Line, e.Msg) }

// SkipError says a case was not run, and why; Run returns it instead of nil or
// a failure. Reasons are "needs security" and "core: not implemented".
type SkipError struct{ Reason string }

// Error returns the reason.
func (e *SkipError) Error() string { return "skipped: " + e.Reason }

// SkipSecurity is the reason of a case that needs security=required.
const SkipSecurity = "needs security"

// SkipNotImplemented is the reason of a case that reached a core function that
// has no body yet.
const SkipNotImplemented = "core: not implemented"

// IsSkip reports whether err is a [SkipError] and returns its reason.
func IsSkip(err error) (reason string, ok bool) {
	var s *SkipError
	if errors.As(err, &s) {
		return s.Reason, true
	}
	return "", false
}

// Summary counts the cases of a run, for one file.
type Summary struct {
	File                     string
	Cases, Passed, Failed    int
	Skipped, SkippedSecurity int // SkippedSecurity is part of Skipped
	Failures                 []string
	FirstSkip                string
}
