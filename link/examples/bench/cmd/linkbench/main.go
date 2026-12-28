// Command linkbench is the benchmark program of the Go runtime of Link (docs/benchmarks-run.md of the link repository). It is
// the host, the device or both of the Bench service, at the layers gen, raw and codec and at the baselines, and it writes the JSON
// of docs/benchmarks-format.md.
//
//	go build -o linkbench ./bench/cmd/linkbench
//	linkbench --role device --transport udp --bind 127.0.0.1:47000 --addr 127.0.0.1:47001 --pair-id p-1 --case echo.200 --out device.json
//	linkbench --role host   --transport udp --bind 127.0.0.1:47001 --addr 127.0.0.1:47000 --pair-id p-1 --case echo.200 --out host.json
//
// The lines of its output are READY, START, END and WROTE FILE (and PTY PATH from a serial device); everything else goes to
// the standard error. The exit code is 0 when every entry is valid, 1 when one is not, 2 for a mistake in the command line or a build
// that is not a release build, and 3 when the transport could not be opened.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, releaseCheck)) }

// run is the program: it returns the exit code. check is the test that the build is a release build; a test passes nil.
func run(args []string, out, errw io.Writer, check func() error) int {
	o, err := parse(args, errw)
	if err != nil {
		fmt.Fprintln(errw, err)
		return exitUsage
	}
	if check != nil {
		if err := check(); err != nil {
			fmt.Fprintln(errw, "not a release build:", err)
			return exitUsage
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if o.pairID == "" {
		o.pairID = fmt.Sprintf("p-%d", time.Now().Unix())
	}
	if o.role == "device" {
		return runDevice(ctx, o, out, errw, check != nil)
	}
	return runHost(ctx, o, out, errw, check != nil)
}
