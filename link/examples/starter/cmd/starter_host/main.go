// Command starter_host is the host of the starter over UDP: it talks to the device
// of examples/starter (the C device or the C++ device of runtime-cpp, a Go device, an
// ESP32-S3) and runs the eight phases of package host.
//
//	starter_host LOCAL_PORT REMOTE_PORT [REMOTE_HOST]
//
// It binds LOCAL_PORT (on 127.0.0.1 when the device is on this computer, so that no
// firewall asks), sends to REMOTE_HOST:REMOTE_PORT (default 127.0.0.1) and prints a
// line for each step, each beginning with "host: ". Exit code 0: every check held;
// 1: a check failed, the link failed or the run was not over in 60 s; 2: usage;
// 4: the local port is taken.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"syscall"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/starter/host"
	"github.com/the-protobuf-project/runtime-go/link/udp"
)

const (
	exitFailed = 1
	exitUsage  = 2
	exitPort   = 4
	unit       = 244              // the unit of the devices of the starter
	limit      = 60 * time.Second // the whole run
	loopback   = "127.0.0.1"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

// port reads a port number, 1..65535.
func port(s string) (int, bool) {
	n, err := strconv.Atoi(s)
	return n, err == nil && n >= 1 && n <= 65535
}

// run is the program: the exit code, with the transcript on out and the usage on errw.
func run(args []string, out, errw io.Writer) int {
	local, ok1 := 0, false
	remote, ok2 := 0, false
	if len(args) >= 2 {
		local, ok1 = port(args[0])
		remote, ok2 = port(args[1])
	}
	if len(args) < 2 || len(args) > 3 || !ok1 || !ok2 {
		_, _ = fmt.Fprintln(errw, "usage: starter_host LOCAL_PORT REMOTE_PORT [REMOTE_HOST]")
		return exitUsage
	}
	peer := loopback
	if len(args) == 3 {
		peer = args[2]
	}
	bind := fmt.Sprintf(":%d", local)
	if peer == loopback || peer == "localhost" || peer == "::1" {
		bind = net.JoinHostPort(loopback, strconv.Itoa(local))
	}
	address := net.JoinHostPort(peer, strconv.Itoa(remote))
	_, _ = fmt.Fprintln(out, "host: "+host.Banner(bind, address))
	ctx, stop := context.WithTimeout(context.Background(), limit)
	defer stop()
	l, err := udp.Connect(ctx, address, host.Config(), udp.WithLocal(bind), udp.WithMTU(unit))
	if err != nil {
		_, _ = fmt.Fprintf(out, "host: cannot open the socket on %s: %v\n", bind, err)
		if errors.Is(err, syscall.EADDRINUSE) {
			return exitPort
		}
		return exitFailed
	}
	err = host.Run(ctx, l, out)
	if cerr := l.Close(); err == nil && cerr != nil {
		_, _ = fmt.Fprintf(out, "host: closing the link: %v\n", cerr)
	}
	if err != nil {
		return exitFailed
	}
	return 0
}
