//go:build runtime_plainbanner

package grpc

import (
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
)

// The plain banner, built with the runtime_plainbanner tag: the same facts as
// the default banner as aligned text, from the standard library alone. A
// release binary that wants to be small loses go-figure, tablewriter and their
// width tables; the server itself, HTTP/3 included, is unchanged.

// renderBanner writes f as a name line, a build line and an aligned summary.
func renderBanner(w io.Writer, f bannerFacts) {
	_, _ = fmt.Fprintf(w, "%s\n\nVersion: %s * Environment: %s * Build: #%s\n\n",
		f.Name, f.Version, strings.ToUpper(string(f.Environment)), f.Build)

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "SECTION\tCOMPONENT\tADDRESS\tDETAIL")
	prev := ""
	for _, r := range f.Rows {
		// A section is named once, on its first row, as the table merges it.
		section := r.Section
		if section == prev {
			section = ""
		}
		prev = r.Section
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", section, r.Component, r.Address, r.Detail)
	}
	_ = tw.Flush()
	_, _ = fmt.Fprintln(w)
}
