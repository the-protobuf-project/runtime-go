// Package host is the host of the starter: it runs eight phases against any
// device that serves the Thermometer service of examples/starter, and says what it
// sees in lines that begin with "host: ", the same lines as the C host of runtime-cpp
// and, for the phases they share, the Kotlin host of runtime-kotlin.
//
// The phases are: the session and the names, three readings of the topic,
// ConfigureReporting (an interval and the readings that follow it), the edges of
// ConfigureReporting (too short, too long), ReplayReadings with a consumer that is
// slower than the device, a count that the device refuses, a replay that the host
// cancels, and a replay that runs into its deadline. After the last two a replay
// must still work: the device freed its state.
package host

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	thermo "github.com/the-protobuf-project/runtime-go/link/examples/starter/generated/host/acme/thermo/v1/link"
	table "github.com/the-protobuf-project/runtime-go/link/examples/starter/generated/host/link"
)

// Phases is the number of phases of [Run].
const Phases = 8

// timeout is how long one phase waits for the device.
const timeout = 10 * time.Second

// Host is one run of the phases over one link.
type Host struct {
	ctx context.Context
	l   link.Link
	svc *thermo.Thermometer
	out io.Writer
	rd  *readings
}

// Banner is the first line of a run: it names the program and the two ends.
func Banner(local, remote string) string {
	return fmt.Sprintf("starter_host (Go, runtime-go), UDP %s to %s", local, remote)
}

// TableLine says what the generated table of the host holds; the device prints the
// same numbers, and a test compares the two lines.
func TableLine() string {
	return fmt.Sprintf("table: %d names, names digest 0x%08x, schema digest 0x%08x",
		table.NamesCount, table.NamesDigests[len(table.NamesDigests)-1], table.SchemaDigest)
}

// Config is the configuration of a host link: the table of the starter and the
// defaults of the runtime. Make the link with it, so that the ids are the table's.
func Config() link.Config { return table.Config(link.NewConfig()) }

// Run runs the phases over l, which must have been made with [Config]. It writes
// the lines of the run to out, each beginning with "host: ", and returns nil when
// every check held, else an error that names the phase. It does not close l.
func Run(ctx context.Context, l link.Link, out io.Writer) error {
	h := &Host{ctx: ctx, l: l, svc: thermo.UseThermometer(l), out: out, rd: newReadings()}
	sctx, stop := context.WithCancel(ctx)
	defer stop()
	sub, err := h.svc.PublishReading.Subscribe(sctx)
	if err != nil {
		return err
	}
	go h.rd.collect(sub)
	h.say(TableLine())
	phases := [Phases]func() error{h.open, h.readings, h.configure, h.edges, h.replay, h.refused, h.cancel, h.deadline}
	for i, phase := range phases {
		if err := phase(); err != nil {
			h.say("FAILED in phase %d: %v", i, err)
			return fmt.Errorf("phase %d: %w", i, err)
		}
	}
	h.say("all %d phases passed", Phases)
	return nil
}

// say writes one line of the transcript.
func (h *Host) say(format string, args ...any) {
	_, _ = fmt.Fprintf(h.out, "host: "+format+"\n", args...)
}

// within is a context that ends after the time one phase may take.
func (h *Host) within() (context.Context, context.CancelFunc) {
	return context.WithTimeout(h.ctx, timeout)
}

// status is the code that err carries: 0 for nil, the code of a status error, and
// any other error is a failure of the run, not an answer of the device.
func status(err error) (link.Code, error) {
	var se *link.StatusError
	switch {
	case err == nil:
		return link.CodeOK, nil
	case errors.As(err, &se):
		return se.Code, nil
	}
	return 0, err
}
