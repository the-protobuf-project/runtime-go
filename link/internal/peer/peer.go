package peer

import (
	"context"
	"errors"
	"io"
)

// ErrNotImplemented marks a function of the skeleton that has no body yet.
var ErrNotImplemented = errors.New("link/peer: not implemented")

// Run runs the peer: it parses args (none for lockstep, "--udp L P [--bad
// PROFILE]" for real time), prints the banner, reads commands from in and writes
// answers to out until quit or the end of in. The result is the exit code: 0, or
// 2 for a bad command line.
func Run(ctx context.Context, args []string, in io.Reader, out io.Writer) int { return 2 }
