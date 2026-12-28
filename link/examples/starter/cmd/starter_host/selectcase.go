package main

import (
	"context"
	"io"
	"strings"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/examples/starter/host"
)

// splitCase takes "-case NAME" or "-case=NAME" out of args, wherever it stands, and
// returns the rest and the name: "" for the eight phases, or "bounds". ok is false for
// a name that is none of the two, or a -case with no name.
func splitCase(args []string) (rest []string, name string, ok bool) {
	for i := 0; i < len(args); i++ {
		switch a := args[i]; {
		case a == "-case" || a == "--case":
			if i+1 >= len(args) {
				return nil, "", false
			}
			name = args[i+1]
			i++
		case strings.HasPrefix(a, "-case=") || strings.HasPrefix(a, "--case="):
			_, name, _ = strings.Cut(a, "=")
		default:
			rest = append(rest, a)
		}
	}
	return rest, name, name == "" || name == "phases" || name == "bounds"
}

// runCase runs the case that the command line named over l.
func runCase(ctx context.Context, name string, l link.Link, out io.Writer) error {
	if name == "bounds" {
		return host.Bounds(ctx, l, out)
	}
	return host.Run(ctx, l, out)
}
