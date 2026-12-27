package peer

import (
	"context"
	"fmt"
	"io"
	"os"
)

// Run runs the peer: it parses args (none for lockstep, "--udp L P [--bad
// PROFILE]" for real time), prints the banner, reads commands from in and writes
// answers to out until quit or the end of in. The result is the exit code: 0, or
// 2 for a bad command line, which prints a usage line on stderr and no banner.
func Run(ctx context.Context, args []string, in io.Reader, out io.Writer) int {
	if len(args) == 0 {
		newLockstep(out).serve(in)
		return 0
	}
	cfg, err := parseRealTime(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, "linkpeer:", err)
		fmt.Fprintln(os.Stderr, "usage: linkpeer [--udp LOCAL_PORT PEER_PORT [--bad mild|harsh|reorder-heavy]]")
		return 2
	}
	return runRealTime(ctx, cfg, in, out)
}
