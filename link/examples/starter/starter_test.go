package starter_test

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/examples/starter/device"
	"github.com/the-protobuf-project/runtime-go/link/examples/starter/host"
	"github.com/the-protobuf-project/runtime-go/link/memory"
)

// lines is the lines a device says, safe for the goroutines that say them.
type lines struct {
	mu sync.Mutex
	v  []string
}

func (l *lines) add(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.v = append(l.v, s)
}

func (l *lines) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.v...)
}

// has counts the lines that contain s.
func has(v []string, s string) int {
	n := 0
	for _, x := range v {
		if strings.Contains(x, s) {
			n++
		}
	}
	return n
}

// TestHostAgainstTheGoDevice runs the eight phases of the host against the device
// written on the generated code of the role device, over a wire in memory. It takes
// the time the phases take (a slow consumer, a deadline): about eight seconds.
func TestHostAgainstTheGoDevice(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	w := memory.NewWire()
	defer w.Close()
	hl, err := memory.Connect(ctx, w.A(), host.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hl.Close() }()
	dl, err := memory.Connect(ctx, w.B(), device.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dl.Close() }()
	var said lines
	stop, err := device.New(dl, said.add).Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	var out bytes.Buffer
	if err := host.Run(ctx, hl, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	got := strings.Split(strings.TrimSpace(out.String()), "\n")
	for _, want := range []string{
		"host: table: 3 names, names digest 0xf96d1da9, schema digest 0x2dd3c53d",
		"host: session open: names agreed 3, schemas equal true",
		"host: PublishReading: 3 readings, ",
		"host: ConfigureReporting: asked 100 ms, answered 100 ms, status 0",
		"host: ConfigureReporting: readings now arrive every ",
		"host: ConfigureReporting: asked 50 ms, status 0, answered 100 ms",
		"host: ConfigureReporting: asked 61000 ms, status 3, answered 0 ms",
		"host: ReplayReadings: 10 items in order, ",
		"host: ReplayReadings: count 61 refused, status 3 (INVALID_ARGUMENT), 0 items",
		"host: ReplayReadings: count 0 refused, status 3 (INVALID_ARGUMENT), 0 items",
		"host: ReplayReadings: cancelled after the device offered an item, status 1 (CANCELLED)",
		"host: ReplayReadings: after the cancel, 5 items in order, ",
		"host: ReplayReadings: deadline passed after ",
		"host: ReplayReadings: after the deadline, 3 items in order, ",
		"host: all 8 phases passed",
	} {
		if has(got, want) != 1 {
			t.Errorf("the transcript has %d lines with %q", has(got, want), want)
		}
	}
	dev := said.all()
	for _, want := range []string{
		"ConfigureReporting served: 100 ms asked, now 100 ms",
		"ConfigureReporting served: 50 ms asked, now 100 ms",
		"ConfigureReporting served: 61000 ms asked (refused)",
		"ReplayReadings served: 10 asked, 10 in the ring",
		"ReplayReadings served: 61 (refused)",
		"ReplayReadings served: 0 (refused)",
	} {
		if has(dev, want) != 1 {
			t.Errorf("the device said %d lines with %q: %v", has(dev, want), want, dev)
		}
	}
	// The cancel phase ends once as cancelled; the deadline phase as cancelled or as deadline exceeded.
	if n := has(dev, "ReplayReadings ended: "); n != 2 {
		t.Errorf("the device reported %d ended replays, want 2 (cancel, deadline): %v", n, dev)
	}
}
