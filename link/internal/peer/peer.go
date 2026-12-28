package peer

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

const usage = "usage: linkpeer [--key HEX64 [--key-id N] [--wrong-key]] | linkpeer --udp LOCAL_PORT PEER_PORT [--bad mild|harsh|reorder-heavy] | linkpeer --can-udp LOCAL_PORT PEER_PORT [--fd]"

// Run runs the peer: it parses args (the options of a protected peer for
// lockstep, see interop.md section 10, or "--udp L P [--bad PROFILE]" or "--can-udp L P [--fd]" for real time), prints the banner, reads commands from in and writes
// answers to out until quit or the end of in. The result is the exit code: 0, or
// 2 for a bad command line, which prints a usage line on stderr and no banner.
func Run(ctx context.Context, args []string, in io.Reader, out io.Writer) int {
	if len(args) == 0 || (args[0] != "--udp" && args[0] != "--can-udp") {
		opts, err := parseLockstep(args)
		var sec *core.Security
		if err == nil && opts.key != nil {
			sec, err = opts.security()
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "linkpeer:", err)
			fmt.Fprintln(os.Stderr, usage)
			return 2
		}
		l := newLockstep(out)
		l.exec.h.sec = sec
		l.serve(in)
		return 0
	}
	cfg, err := parseRealTime(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, "linkpeer:", err)
		fmt.Fprintln(os.Stderr, usage)
		return 2
	}
	return runRealTime(ctx, cfg, in, out)
}
