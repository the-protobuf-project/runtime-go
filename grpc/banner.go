//go:build !runtime_plainbanner

package grpc

import (
	"fmt"
	"io"
	"strings"

	"github.com/common-nighthawk/go-figure"
	"github.com/fatih/color"
	"github.com/olekukonko/tablewriter"
	"github.com/olekukonko/tablewriter/renderer"
	"github.com/olekukonko/tablewriter/tw"
	"github.com/the-protobuf-project/runtime-go/grpc/options"
)

// The default banner: the service name in ASCII art, a colored build line and
// a color-coded summary table. Build with the runtime_plainbanner tag to get
// banner_plain.go instead, which drops go-figure and tablewriter.

// section color palette: each protocol layer gets its own tint.
var (
	colorGRPC = color.New(color.FgCyan, color.Bold).SprintFunc()
	colorMCP  = color.New(color.FgYellow, color.Bold).SprintFunc()
	colorA2A  = color.New(color.FgMagenta, color.Bold).SprintFunc()
	colorHTTP = color.New(color.FgGreen, color.Bold).SprintFunc()
)

// renderBanner writes f as ASCII art, a build line and a summary table.
func renderBanner(w io.Writer, f bannerFacts) {
	magenta := color.New(color.FgMagenta, color.Bold).SprintFunc()
	lines := figure.NewFigure(f.Name, "speed", true).Slicify()
	first, last := 0, len(lines)
	for first < last && strings.TrimSpace(lines[first]) == "" {
		first++
	}
	for last > first && strings.TrimSpace(lines[last-1]) == "" {
		last--
	}
	for _, l := range lines[first:last] {
		_, _ = fmt.Fprintln(w, magenta(l))
	}

	dim := color.New(color.Faint).SprintFunc()
	sep := dim(" * ")
	_, _ = fmt.Fprintf(w, "\n%s%s%s%s%s\n\n",
		color.New(color.FgWhite, color.Bold).Sprintf("Version: %s", f.Version),
		sep,
		fmt.Sprintf("Environment: %s", envColor(f.Environment)),
		sep,
		dim("Build: #"+f.Build),
	)

	data := make([][]string, 0, len(f.Rows))
	for _, r := range f.Rows {
		data = append(data, []string{sectionColor(r.Section)(r.Section), r.Component, r.Address, r.Detail})
	}
	t := tablewriter.NewTable(w,
		tablewriter.WithRenderer(renderer.NewBlueprint(tw.Rendition{
			Settings: tw.Settings{
				Separators: tw.Separators{BetweenRows: tw.On},
			},
		})),
		tablewriter.WithConfig(tablewriter.Config{
			Header: tw.CellConfig{
				Alignment: tw.CellAlignment{Global: tw.AlignCenter},
			},
			Row: tw.CellConfig{
				Merging:   tw.CellMerging{Mode: tw.MergeHierarchical},
				Alignment: tw.CellAlignment{Global: tw.AlignLeft},
			},
		}),
	)
	t.Header([]string{"Section", "Component", "Address", "Detail"})
	_ = t.Bulk(data)
	_ = t.Render()
	_, _ = fmt.Fprintln(w)
}

// sectionColor returns the color function for a given section label.
func sectionColor(section string) func(...interface{}) string {
	switch {
	case strings.HasPrefix(section, "gRPC"):
		return colorGRPC
	case strings.HasPrefix(section, "MCP"):
		return colorMCP
	case strings.HasPrefix(section, "A2A"):
		return colorA2A
	default:
		return colorHTTP
	}
}

// envColor returns a colored environment label.
func envColor(env options.ServerEnvironment) string {
	label := strings.ToUpper(string(env))
	switch env {
	case options.Production:
		return color.New(color.FgRed, color.Bold).Sprint(label)
	case options.Staging:
		return color.New(color.FgYellow, color.Bold).Sprint(label)
	case options.Debug, options.Development:
		return color.New(color.FgGreen, color.Bold).Sprint(label)
	default:
		return color.New(color.FgWhite).Sprint(label)
	}
}
