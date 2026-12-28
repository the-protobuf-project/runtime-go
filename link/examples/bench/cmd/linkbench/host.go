package main

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/bench/cells"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/runner"
)

// Exit codes (benchmarks-run.md, section 2).
const (
	exitOK      = 0 // every entry valid
	exitInvalid = 1 // the program ran and at least one entry is invalid
	exitUsage   = 2 // usage, or a build that is not a release build
	exitNoOpen  = 3 // the transport could not be opened
)

// runHost runs the cells of a host or of a process with both ends and writes the file. It returns the exit code.
func runHost(ctx context.Context, o *options, out, errw io.Writer, releaseOK bool) int {
	cs, err := expand(o)
	if err != nil {
		fmt.Fprintln(errw, err)
		return exitUsage
	}
	doc := newDoc(o, time.Now(), releaseOK)
	opts := runner.Options{Calls: o.calls, Runs: o.runs, Warmup: o.warmup, Histogram: o.histogram,
		Start: func() { fmt.Fprintln(out, "START") }, End: func() { fmt.Fprintln(out, "END") }}
	var sd *side
	for _, layer := range o.layers {
		for _, c := range cs {
			var e report.Entry
			switch layer {
			case "codec":
				e = cells.CodecEntry(template(o, c, "codec", "both"), c)
				e.Transport, e.Label, e.UnitBytes, e.InFlight = "none", "host", 0, 1
			case "gen", "raw":
				if sd == nil {
					if sd, err = hostSide(o); err != nil {
						fmt.Fprintln(errw, err)
						return exitUsage
					}
					defer sd.close()
					doc.Config = record(hostConfig(o.unit, false, o.variant), o.transport)
				}
				o2 := opts
				o2.Slow = c.Reading
				o2.Histogram = o.histogram || c.Reading
				e = runner.Execute(ctx, linkCell(o, sd, c, layer), o2)
			case "grpc", "connect", "mqtt_plain":
				if err := checkBaseline(o, c, layer); err != nil {
					if slices.Contains(o.cases, "all") {
						continue // "all" lists streams too; a baseline runs the echo cases of it
					}
					fmt.Fprintln(errw, errUsage, err)
					return exitUsage
				}
				if !slices.ContainsFunc(doc.Software.Baseline, func(b report.Baseline) bool { return b.Layer == layer }) {
					doc.Software.Baseline = append(doc.Software.Baseline, baselineInfo(o, layer))
				}
				e = runner.Execute(ctx, baselineCell(o, c, layer), opts)
			default:
				fmt.Fprintf(errw, "%v: the layer %q is not one this program runs\n", errUsage, layer)
				return exitUsage
			}
			doc.Results = append(doc.Results, e)
		}
	}
	finish(doc)
	if err := report.Write(o.out, doc); err != nil {
		fmt.Fprintln(errw, "writing the file:", err)
		return exitUsage
	}
	fmt.Fprintln(out, "WROTE "+o.out)
	code := exitOK
	for _, e := range doc.Results {
		if !e.Valid {
			if code == exitOK {
				code = exitInvalid
			}
			if strings.HasPrefix(*e.InvalidReason, "open:") {
				code = exitNoOpen
			}
			fmt.Fprintf(errw, "invalid: %s %s: %s\n", e.Case, e.Layer, *e.InvalidReason)
		}
	}
	return code
}
