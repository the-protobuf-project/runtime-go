package vec

import (
	"fmt"
	"regexp"
	"strings"
)

// shownFailures is how many failed cases of one file the status report writes
// in full.
const shownFailures = 8

var caseOf = regexp.MustCompile("^[^:]+:\\d+: case ([a-z0-9_]+):")

// StatusMarkdown writes the report for the engine: the table of Table, then for
// each file with failures the failed cases and the first failing step of the
// first few.
func StatusMarkdown(sums []Summary) string {
	var b strings.Builder
	b.WriteString("# Vector status\n\nWritten by `go test ./internal/vec` when LINK_VEC_REPORT is set; overwritten at each run.\n\n")
	b.WriteString("```\n" + Table(sums) + "```\n")
	for _, s := range sums {
		if s.Failed == 0 {
			continue
		}
		fmt.Fprintf(&b, "\n## %s: %d failed\n\nFailed cases: ", s.File, s.Failed)
		names := make([]string, len(s.Failures))
		for i, f := range s.Failures {
			names[i] = "`" + failedCase(f) + "`"
		}
		b.WriteString(strings.Join(names, ", ") + "\n\nFirst failing step of the first cases:\n\n")
		for i, f := range s.Failures {
			if i == shownFailures {
				break
			}
			fmt.Fprintf(&b, "- %s\n", strings.ReplaceAll(f, "\n", " "))
		}
	}
	return b.String()
}

func failedCase(msg string) string {
	if m := caseOf.FindStringSubmatch(msg); m != nil {
		return m[1]
	}
	return "?"
}
