package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// list is a repeatable flag.
type list []string

func (l *list) String() string     { return strings.Join(*l, ",") }
func (l *list) Set(v string) error { *l = append(*l, v); return nil }

// options are the switches of benchmarks-run.md, section 2, and the few more that a Go pair needs.
type options struct {
	role, transport, bind, addr, broker, device, prefix string
	baud, unit, inFlight, calls, runs, warmup, reading  int
	cases, layers                                       list
	sizes                                               []int
	deliveredBy, pairID, label, out, variant            string
	histogram                                           bool
	linkCommit, runtimeCommit, protoSHA, lockSHA        string
	runtimeDirty                                        bool
	idle                                                time.Duration
	command                                             string
}

// baselinesOnly reports whether every layer is a baseline outside Link, which runs in one process.
func baselinesOnly(layers list) bool {
	for _, l := range layers {
		if !isBaseline(l) {
			return false
		}
	}
	return len(layers) > 0
}

// defaultSizes is the default list of --sizes.
var defaultSizes = []int{8, 12, 128, 200, 1024}

// defaultUnit is the unit size of each transport (benchmarks-transports.md, section 1).
var defaultUnit = map[string]int{"memory": 244, "udp": 1400, "serial": 244, "mqtt": 1100, "can": 244, "loopback_h2": 0}

// errUsage marks a mistake in the command line: exit code 2.
var errUsage = errors.New("usage")

// parse reads the command line. A mistake is an error that wraps errUsage.
func parse(args []string, errw io.Writer) (*options, error) {
	o := &options{command: "linkbench " + strings.Join(args, " ")}
	fs := flag.NewFlagSet("linkbench", flag.ContinueOnError)
	fs.SetOutput(errw)
	sizes := fs.String("sizes", "8,12,128,200,1024", "data lengths N of echo.N, feed.N and sink.N, each 0 to 1024")
	fs.StringVar(&o.role, "role", "", "host, device or both (both only with --transport memory)")
	fs.StringVar(&o.transport, "transport", "memory", "memory, udp, serial, mqtt, can, loopback_h2 (baselines)")
	fs.StringVar(&o.bind, "bind", "", "udp and can: the local HOST:PORT; serial host: none")
	fs.StringVar(&o.addr, "addr", "", "udp and can: the remote HOST:PORT; serial host: the path of the tty")
	fs.StringVar(&o.broker, "broker", "tcp://127.0.0.1:1883", "mqtt: the URL of the broker")
	fs.StringVar(&o.device, "device", "bench-1", "mqtt: the device id")
	fs.StringVar(&o.prefix, "prefix", "tpp/link", "mqtt: the topic prefix")
	fs.IntVar(&o.baud, "baud", 0, "serial on a real line (ignored on a pty)")
	fs.IntVar(&o.unit, "unit", 0, "the unit size; default per transport")
	fs.Var(&o.cases, "case", "a case name or all; repeatable")
	fs.Var(&o.layers, "layer", "gen, raw, codec, mqtt_plain, grpc or connect; repeatable")
	fs.IntVar(&o.inFlight, "in-flight", 1, "1 or 8")
	fs.IntVar(&o.calls, "calls", 0, "calls in a run; 0 is auto")
	fs.IntVar(&o.runs, "runs", 0, "runs; 0 is auto")
	fs.IntVar(&o.warmup, "warmup", 0, "warm-up calls; 0 is auto")
	fs.IntVar(&o.reading, "reading-period-ms", 0, "0, or 250 for echo.12.reading250")
	fs.StringVar(&o.pairID, "pair-id", "", "the join key of a pair; the host makes one when it has none")
	fs.StringVar(&o.label, "label", "mac-1", "host_label of the result file")
	fs.StringVar(&o.out, "out", "", "the JSON file")
	fs.BoolVar(&o.histogram, "histogram", false, "write rtt_histogram_us")
	fs.StringVar(&o.variant, "variant", "plain", "plain, trace_off, trace_empty or trace_ring")
	fs.StringVar(&o.deliveredBy, "delivered-by", "", "board runs only; never used by this program")
	fs.StringVar(&o.linkCommit, "link-commit", "", "commit of the link repository, for the file")
	fs.StringVar(&o.runtimeCommit, "runtime-commit", "", "commit of runtime-go, for the file")
	fs.BoolVar(&o.runtimeDirty, "runtime-dirty", false, "the tree of runtime-go had changes in link/")
	fs.StringVar(&o.protoSHA, "bench-proto-sha256", "", "sha256 of bench.binpb, for the file")
	fs.StringVar(&o.lockSHA, "link-lock-sha256", "", "sha256 of link.lock, for the file")
	fs.DurationVar(&o.idle, "idle", 20*time.Second, "device: stop when no session has been open for this long")
	if err := fs.Parse(args); err != nil {
		return nil, fmt.Errorf("%w: %v", errUsage, err)
	}
	return o, o.check(*sizes)
}

// check validates the switches and fills the defaults.
func (o *options) check(sizes string) error {
	bad := func(f string, a ...any) error { return fmt.Errorf("%w: "+f, append([]any{errUsage}, a...)...) }
	for _, s := range strings.Split(sizes, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 0 || n > 1024 {
			return bad("--sizes: %q is not a length of 0 to 1024", s)
		}
		o.sizes = append(o.sizes, n)
	}
	if _, ok := defaultUnit[o.transport]; !ok {
		return bad("--transport %q is not one of memory, udp, serial, mqtt, can, loopback_h2", o.transport)
	}
	if o.unit == 0 {
		o.unit = defaultUnit[o.transport]
	}
	switch {
	case o.role != "host" && o.role != "device" && o.role != "both":
		return bad("--role is host, device or both")
	case o.role == "both" && o.transport != "memory" && o.transport != "loopback_h2" && !baselinesOnly(o.layers):
		return bad("--role both only with --transport memory, or with the baseline layers grpc, connect and mqtt_plain")
	case o.inFlight != 1 && o.inFlight != 8:
		return bad("--in-flight is 1 or 8")
	case o.out == "":
		return bad("--out FILE is required")
	case o.reading != 0 && o.reading != 250:
		return bad("--reading-period-ms is 0 or 250")
	case o.role != "both" && o.transport != "memory" && o.pairID == "" && o.role == "device":
		return bad("--pair-id is required for a device")
	case o.transport == "memory" && o.unit != 20 && o.unit != 244 && o.unit != 1400:
		return bad("--unit of memory is 20, 244 or 1400")
	case o.variant != "plain" && o.variant != "trace_off" && o.variant != "trace_empty" && o.variant != "trace_ring":
		return bad("--variant is plain, trace_off, trace_empty or trace_ring")
	case o.deliveredBy != "":
		return bad("--delivered-by is for board runs, and this program runs on no board")
	}
	if len(o.layers) == 0 {
		o.layers = list{"gen"}
	}
	if len(o.cases) == 0 {
		o.cases = list{"all"}
	}
	return nil
}
