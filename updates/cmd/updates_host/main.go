package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/udp"
	"github.com/the-protobuf-project/runtime-go/updates"
)

const (
	exitOther = 1
	exitUsage = 2
	exitPort  = 4
	unit      = 244 // the unit of the devices of the examples
)

// args is the command line.
type args struct {
	port            int
	device          string
	image, manifest string
	attempt         uint
	trial           string
	noApply         bool
	chunk           int
	timeout         int
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func parse(argv []string, errw io.Writer) (args, bool) {
	var a args
	f := flag.NewFlagSet("updates_host", flag.ContinueOnError)
	f.SetOutput(errw)
	f.IntVar(&a.port, "port", 0, "the local UDP port")
	f.StringVar(&a.device, "device", "", "the device: HOST:PORT, or a port of this computer")
	f.StringVar(&a.image, "image", "", "the image file")
	f.StringVar(&a.manifest, "manifest", "", "the signed manifest file")
	f.UintVar(&a.attempt, "attempt", 7, "the attempt id; the same id goes on with the same attempt")
	f.StringVar(&a.trial, "in-trial", "confirm", "confirm, revert or wait")
	f.BoolVar(&a.noApply, "no-apply", false, "stop when the image is on the device")
	f.IntVar(&a.chunk, "chunk", 0, "a wish for the chunk size, a multiple of 16")
	f.IntVar(&a.timeout, "timeout-s", 600, "the longest run in seconds")
	if f.Parse(argv) != nil {
		return a, false
	}
	if a.port < 1 || a.port > 65535 || a.device == "" || a.image == "" || a.manifest == "" || a.attempt == 0 || a.attempt > 1<<32-1 || a.timeout < 1 {
		f.Usage()
		return a, false
	}
	if !strings.Contains(a.device, ":") {
		a.device = "127.0.0.1:" + a.device
	}
	return a, true
}

// options are the choices of the run; false for a word that is none of --in-trial.
func (a *args) options() (updates.RunOptions, bool) {
	trial, ok := map[string]updates.Trial{"confirm": updates.TrialConfirm, "revert": updates.TrialRevert, "wait": updates.TrialLeave}[a.trial]
	limit := time.Duration(a.timeout) * time.Second
	return updates.RunOptions{NoApply: a.noApply, Trial: trial, Chunk: a.chunk, Connect: limit}, ok
}

// release reads the two files.
func (a *args) release() (*updates.Release, *os.File, error) {
	b, err := os.ReadFile(a.manifest)
	if err != nil {
		return nil, nil, err
	}
	var s updates.Signed
	if uerr := s.UnmarshalBinary(b); uerr != nil {
		return nil, nil, uerr
	}
	f, err := os.Open(a.image)
	if err != nil {
		return nil, nil, err
	}
	st, err := f.Stat()
	if err == nil {
		var r *updates.Release
		if r, err = updates.NewRelease(s, f, st.Size()); err == nil {
			return r, f, nil
		}
	}
	_ = f.Close()
	return nil, nil, err
}

func run(ctx context.Context, argv []string, out, errw io.Writer) int {
	a, ok := parse(argv, errw)
	opt, known := a.options()
	if !ok || !known {
		return exitUsage
	}
	rel, image, err := a.release()
	if err != nil {
		_, _ = fmt.Fprintln(errw, "host:", err)
		return exitUsage
	}
	defer func() { _ = image.Close() }()
	local := fmt.Sprintf(":%d", a.port)
	if strings.HasPrefix(a.device, "127.0.0.1:") {
		local = "127.0.0.1" + local
	}
	_, _ = fmt.Fprintf(out, "host: updates_host (Go, runtime-go), UDP %s to %s\n", local, a.device)
	p := printer{out: out}
	h, err := updates.Connect(ctx, func(ctx context.Context, cfg link.Config) (link.Link, error) {
		cfg.MaxPacket = unit
		return udp.Connect(ctx, a.device, cfg, udp.WithLocal(local), udp.WithMTU(unit))
	}, updates.WithRecorder(p.record))
	if err != nil {
		_, _ = fmt.Fprintln(out, "host: cannot open the link:", err)
		if errors.Is(err, syscall.EADDRINUSE) {
			return exitPort
		}
		return exitOther
	}
	defer func() { _ = h.Close() }()
	ctx, cancel := context.WithTimeout(ctx, time.Duration(a.timeout)*time.Second)
	defer cancel()
	rec, err := h.Run(ctx, rel, uint32(a.attempt), opt)
	_, _ = fmt.Fprintf(out, "host: outcome %d (%s) reason %d (%s) segments %d sent %d resent %d calls %d errors %d\n", rec.Outcome, rec.Outcome, rec.OutcomeReason, rec.OutcomeReason,
		rec.Segments, rec.BytesSent, rec.Resent, rec.Calls, rec.ErrorCount)
	if err != nil {
		_, _ = fmt.Fprintln(out, "host:", err)
	}
	return exitOf(rec.Outcome, err)
}

func exitOf(o updates.Outcome, err error) int {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return 24
	case err != nil || o == updates.OutcomeNone:
		return exitOther
	case o == updates.OutcomeConfirmed:
		return 0
	}
	return 18 + int(o)
}

// printer says a line for each change of the state.
type printer struct {
	out  io.Writer
	last updates.State
}

func (p *printer) record(r updates.Attempt) {
	if r.State == p.last && r.Outcome == updates.OutcomeNone {
		return
	}
	p.last = r.State
	_, _ = fmt.Fprintf(p.out, "host: record attempt %d state %d (%s) offset %d of %d segments %d sent %d resent %d calls %d errors %d\n", r.ID, r.State, r.State, r.Offset, r.Size, r.Segments,
		r.BytesSent, r.Resent, r.Calls, r.ErrorCount)
}
