package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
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

// usageUDP is the usage over UDP; -case bounds runs the case of the starter README instead of the eight phases.
const usageUDP = "usage: starter_host [-case bounds] LOCAL_PORT REMOTE_PORT [REMOTE_HOST]"

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

// port reads a port number, 1..65535.
func port(s string) (int, bool) {
	n, err := strconv.Atoi(s)
	return n, err == nil && n >= 1 && n <= 65535
}

// run is the program: the exit code, with the transcript on out and the usage on errw.
func run(args []string, out, errw io.Writer) int {
	args, name, known := splitCase(args)
	if !known {
		_, _ = fmt.Fprintln(errw, usageUDP+"\n"+mqttUsage)
		return exitUsage
	}
	if len(args) > 0 && strings.HasPrefix(args[0], "-") {
		return runMQTT(args, name, out, errw)
	}
	local, ok1 := 0, false
	remote, ok2 := 0, false
	if len(args) >= 2 {
		local, ok1 = port(args[0])
		remote, ok2 = port(args[1])
	}
	if len(args) < 2 || len(args) > 3 || !ok1 || !ok2 {
		_, _ = fmt.Fprintln(errw, usageUDP+"\n"+mqttUsage)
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
	err = runCase(ctx, name, l, out)
	if cerr := l.Close(); err == nil && cerr != nil {
		_, _ = fmt.Fprintf(out, "host: closing the link: %v\n", cerr)
	}
	if err != nil {
		return exitFailed
	}
	return 0
}
