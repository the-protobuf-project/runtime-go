package vec

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var nameShape = regexp.MustCompile("^[a-z0-9_]+$")

// line is one line of the file that is not blank or a comment.
type line struct {
	no     int
	raw    string // without comment, trimmed
	tokens []string
}

// block is a case or macro block: its head line and the lines up to end.
type block struct {
	head line
	name string
	body []line
}

// ParseFile reads one .linkvec file and returns its cases in order, with the
// macros resolved. Its errors are [*ParseError]; an unknown directive, step,
// key or name names the file and the line.
func ParseFile(path string) ([]Case, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(filepath.Base(path), data)
}

// Parse reads the text of a vector file; file is the name used in messages.
func Parse(file string, data []byte) ([]Case, error) {
	var lines []line
	for i, l := range strings.Split(string(data), "\n") {
		if c := strings.IndexByte(l, '#'); c >= 0 {
			l = l[:c]
		}
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, line{i + 1, l, strings.Fields(l)})
		}
	}
	if len(lines) == 0 {
		return nil, &ParseError{file, 1, "empty file"}
	}
	if first := lines[0]; first.raw != "linkvec 1" {
		return nil, &ParseError{file, first.no, "the first line is not 'linkvec 1'"}
	}
	blocks, err := readBlocks(file, lines[1:])
	if err != nil {
		return nil, err
	}
	macros := map[string][]Step{}
	for _, b := range blocks {
		if b.head.tokens[0] == "macro" {
			if macros[b.name], err = macroSteps(file, b); err != nil {
				return nil, err
			}
		}
	}
	var cases []Case
	for _, b := range blocks {
		if b.head.tokens[0] == "case" {
			c, err := parseCase(file, b, macros)
			if err != nil {
				return nil, err
			}
			cases = append(cases, c)
		}
	}
	return cases, nil
}

func readBlocks(file string, lines []line) ([]block, error) {
	var out []block
	names := map[string]bool{}
	for i := 0; i < len(lines); {
		head := lines[i]
		kind := head.tokens[0]
		if kind != "case" && kind != "macro" {
			return nil, &ParseError{file, head.no, fmt.Sprintf("unknown directive %q (expected case or macro)", kind)}
		}
		if len(head.tokens) != 2 || !nameShape.MatchString(head.tokens[1]) {
			return nil, &ParseError{file, head.no, "expected '" + kind + " NAME' with lower case, digits and underscore"}
		}
		name := head.tokens[1]
		if names[name] {
			return nil, &ParseError{file, head.no, "the name '" + name + "' is used twice"}
		}
		names[name] = true
		end := -1
		for j := i + 1; j < len(lines); j++ {
			if lines[j].raw == "end" {
				end = j
				break
			}
		}
		if end < 0 {
			return nil, &ParseError{file, head.no, kind + " " + name + " has no 'end'"}
		}
		out = append(out, block{head, name, lines[i+1 : end]})
		i = end + 1
	}
	return out, nil
}

// parseStep parses one step line; an unknown keyword is an unknown directive.
func parseStep(file string, l line) (Step, error) {
	b, ok := builders[l.tokens[0]]
	if !ok {
		return Step{}, &ParseError{file, l.no, fmt.Sprintf("unknown directive %q in '%s'", l.tokens[0], l.raw)}
	}
	enter, fn, err := b(l.tokens[1:])
	if err != nil {
		return Step{}, &ParseError{file, l.no, fmt.Sprintf("%v in '%s'", err, l.raw)}
	}
	return Step{Line: l.no, Text: l.raw, Enter: enter, run: fn}, nil
}

func macroSteps(file string, b block) ([]Step, error) {
	var out []Step
	for _, l := range b.body {
		switch l.tokens[0] {
		case "ref", "link", "ignore", "run", "case", "macro":
			return nil, &ParseError{file, l.no, "a macro holds steps only, no '" + l.tokens[0] + "'"}
		}
		s, err := parseStep(file, l)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

func parseCase(file string, b block, macros map[string][]Step) (Case, error) {
	c := Case{File: file, Name: b.name, Line: b.head.no, Ignored: map[string]bool{}}
	keys := linkKeys{}
	i := 0
header:
	for ; i < len(b.body); i++ {
		l := b.body[i]
		switch l.tokens[0] {
		case "ref":
			c.Ref = strings.TrimSpace(strings.TrimPrefix(l.raw, "ref"))
		case "link":
			if err := keys.add(l.tokens[1:]); err != nil {
				return c, &ParseError{file, l.no, err.Error()}
			}
		case "ignore":
			if len(l.tokens) != 3 || l.tokens[1] != "event" || !knownEvents[l.tokens[2]] {
				return c, &ParseError{file, l.no, "expected 'ignore event NAME' with a known event"}
			}
			c.Ignored[l.tokens[2]] = true
		default:
			break header
		}
	}
	rest := b.body[i:]
	for _, l := range rest {
		switch l.tokens[0] {
		case "ref", "link", "ignore":
			return c, &ParseError{file, l.no, "'" + l.tokens[0] + "' must come before the steps"}
		}
	}
	if len(rest) > 0 && fnKeywords[rest[0].tokens[0]] {
		return parseFnCase(file, c, b, rest)
	}
	var err error
	if c.Link, err = keys.build(); err != nil {
		return c, &ParseError{file, b.head.no, err.Error()}
	}
	for _, l := range rest {
		if l.tokens[0] == "run" {
			ms, ok := macros[l.tokens[len(l.tokens)-1]]
			if len(l.tokens) != 2 || !ok {
				return c, &ParseError{file, l.no, "expected 'run NAME' with a macro of this file"}
			}
			for _, s := range ms {
				s.Macro, s.RunLine = l.tokens[1], l.no
				c.Steps = append(c.Steps, s)
			}
			continue
		}
		s, err := parseStep(file, l)
		if err != nil {
			return c, err
		}
		c.Steps = append(c.Steps, s)
	}
	return c, nil
}
